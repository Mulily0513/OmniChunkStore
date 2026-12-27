// SPDX-License-Identifier: MulanPSL-2.0
package service

import (
	"context"
	"fmt"
	"monitor/cluster"
	"monitor/config/settings"
	etcdapi "monitor/metadata"
	"monitor/observability"
	msg "monitor/transport/protocol/generated"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
)

const (
	osdProbeWorkers        = 16
	osdHealthInterval      = time.Second
	osdObservationInterval = 2 * time.Second
	osdInventoryTimeout    = time.Second
	osdControlTimeout      = 2 * time.Second
	osdProbeTimeout        = 8 * time.Second
)

type osdProbe struct {
	registration msg.OSDManagementRegistration
	conn         *grpc.ClientConn
	client       msg.OSDControlServiceClient

	info            *msg.OSDInfoReply
	fence           *msg.OSDControlFence
	id              int32
	nextObservation time.Time

	due     time.Time
	backoff time.Duration
	running bool
	retired bool
	cancel  context.CancelFunc
}

type osdProbeResult struct {
	node    *osdProbe
	healthy bool
}

func newOSDProbe(ctx context.Context, node msg.OSDManagementRegistration) (*osdProbe, error) {
	conn, err := grpc.DialContext(ctx, node.Endpoint, grpc.WithInsecure())
	if err != nil {
		return nil, err
	}
	return &osdProbe{registration: node, conn: conn, client: msg.NewOSDControlServiceClient(conn)}, nil
}

func ProbeOSDManagement(ctx context.Context, state *cluster.Cluster, metadata *etcdapi.EtcdClient) {
	nodes := make(map[string]*osdProbe)
	results := make(chan osdProbeResult, osdProbeWorkers)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	var refresh time.Time
	active := 0
	defer func() {
		for _, node := range nodes {
			if node.running {
				node.cancel()
			}
			node.conn.Close()
		}
		for ; active > 0; active-- {
			<-results
		}
	}()
	for ctx.Err() == nil {
		now := time.Now()
		if !now.Before(refresh) {
			refresh = now.Add(2 * time.Second)
			refreshOSDProbes(ctx, state, nodes)
		}
		for active < osdProbeWorkers && ctx.Err() == nil {
			var next *osdProbe
			for _, node := range nodes {
				if !node.running && !node.retired && !now.Before(node.due) &&
					(next == nil || node.due.Before(next.due)) {
					next = node
				}
			}
			if next == nil {
				break
			}
			request, cancel := context.WithTimeout(ctx, osdProbeTimeout)
			next.running, next.cancel = true, cancel
			active++
			go func(node *osdProbe, request context.Context) {
				results <- osdProbeResult{node, node.probe(request, state, metadata)}
			}(next, request)
		}
		select {
		case <-ctx.Done():
			return
		case result := <-results:
			active--
			node := result.node
			node.cancel()
			node.running = false
			if node.retired {
				delete(nodes, node.registration.Uuid)
				refresh = time.Time{}
				continue
			}
			if result.healthy || node.backoff == 0 {
				node.backoff = osdHealthInterval
			} else if node.backoff < 4*osdHealthInterval {
				node.backoff *= 2
			}
			node.due = time.Now().Add(node.backoff)
		case <-tick.C:
		}
	}
}

func refreshOSDProbes(ctx context.Context, state *cluster.Cluster, nodes map[string]*osdProbe) {
	request, cancel := context.WithTimeout(ctx, osdInventoryTimeout)
	defer cancel()
	registrations, err := state.OSDManagementRegistrations(request)
	if err != nil {
		if ctx.Err() == nil {
			observability.Warn(ctx, "cannot read OSD management registrations: ", err)
		}
		return
	}
	endpoints := make(map[string]string, len(registrations))
	for _, registration := range registrations {
		endpoints[registration.Uuid] = registration.Endpoint
	}
	for id, node := range nodes {
		if node.retired || endpoints[id] == node.registration.Endpoint {
			continue
		}
		node.conn.Close()
		if node.running {
			node.retired = true
			node.cancel()
		} else {
			delete(nodes, id)
		}
	}
	for _, registration := range registrations {
		if nodes[registration.Uuid] != nil {
			continue
		}
		if node, err := newOSDProbe(request, registration); err == nil {
			nodes[registration.Uuid] = node
		}
	}
}

func (node *osdProbe) inventory(ctx context.Context) (*msg.OSDInfoReply, error) {
	request, cancel := context.WithTimeout(ctx, osdInventoryTimeout)
	defer cancel()
	info, err := node.client.GetInfo(request, &msg.OSDInfoRequest{})
	if err != nil {
		return nil, err
	}
	actual, err := uuid.Parse(info.GetUuid())
	if err != nil || actual.String() != node.registration.Uuid || info.GetStartupId() == "" {
		return nil, fmt.Errorf("OSD management identity mismatch at %s", node.registration.Endpoint)
	}
	return info, nil
}

func (node *osdProbe) initialize(ctx context.Context, state *cluster.Cluster, managed *settings.Manager, metadata *etcdapi.EtcdClient) error {
	info, err := node.inventory(ctx)
	if err != nil {
		return err
	}
	prepare, cancel := context.WithTimeout(ctx, osdControlTimeout)
	defer cancel()
	id, code := state.ProcessApplyIDMessage(prepare, node.registration.Uuid)
	if code != msg.ApplyIDErrorCode_ApplyIdOk {
		return fmt.Errorf("cannot assign OSD identity: %v", code)
	}
	config, err := managed.Dump(prepare)
	if err != nil {
		return err
	}
	effective, err := config.Effective(fmt.Sprintf("osd.%d", id))
	if err != nil {
		return err
	}
	revision, err := metadata.ActiveRevision(prepare)
	if err != nil {
		return err
	}
	fence := &msg.OSDControlFence{
		LeaderRevision: uint64(revision), OsdUuid: node.registration.Uuid, StartupId: info.GetStartupId(),
	}
	request, done := context.WithTimeout(ctx, osdControlTimeout)
	defer done()
	if _, err := node.client.Initialize(request, &msg.InitializeOSDRequest{
		Fence: fence, OsdId: int32(id),
		Config: &msg.ConfigResponse{Revision: effective.Revision, Values: effective.Values},
	}); err != nil {
		return err
	}
	node.info, node.fence, node.id = info, fence, int32(id)
	node.nextObservation = time.Time{}
	return nil
}

func (node *osdProbe) status(ctx context.Context, query *msg.OSDStatusRequest) (*msg.OSDStatusReply, error) {
	request, cancel := context.WithTimeout(ctx, osdInventoryTimeout)
	defer cancel()
	return node.client.GetStatus(request, query)
}

func (node *osdProbe) probe(ctx context.Context, state *cluster.Cluster, metadata *etcdapi.EtcdClient) bool {
	managed := settings.New(metadata)
	if node.fence == nil {
		if err := node.initialize(ctx, state, managed, metadata); err != nil {
			if ctx.Err() == nil {
				observability.Warn(ctx, "OSD initialization failed at ", node.registration.Endpoint, ": ", err)
			}
			return false
		}
	}
	status, err := node.status(ctx, &msg.OSDStatusRequest{})
	if err != nil {
		return false
	}
	if status.GetStartupId() != node.info.GetStartupId() || status.GetOsdId() != node.id {
		node.fence = nil
		return false
	}
	if !status.GetReady() {
		return false
	}
	if len(node.info.GetEndpoints()) != int(node.info.GetShardCount()) {
		info, err := node.inventory(ctx)
		if err != nil {
			return false
		}
		if info.GetStartupId() != status.GetStartupId() {
			node.fence = nil
			return false
		}
		node.info = info
	}
	health, cancel := context.WithTimeout(ctx, osdControlTimeout)
	ready := state.ObserveOSDReady(health, node.id, node.info, status)
	cancel()
	if !ready {
		return false
	}
	state.ObserveOSDIO(node.registration.Uuid, status, time.Now())
	node.syncDesired(ctx, state, managed, metadata, status)
	if !time.Now().Before(node.nextObservation) {
		node.observePGs(ctx, state)
		node.nextObservation = time.Now().Add(osdObservationInterval)
	}
	return true
}

func (node *osdProbe) syncDesired(ctx context.Context, state *cluster.Cluster, managed *settings.Manager,
	metadata *etcdapi.EtcdClient, status *msg.OSDStatusReply) {
	prepare, cancel := context.WithTimeout(ctx, osdControlTimeout)
	defer cancel()
	if config := status.GetConfigStatus(); config != nil && config.GetInstance() == fmt.Sprintf("osd.%d", node.id) {
		if err := managed.Report(prepare, *config); err != nil && ctx.Err() == nil {
			observability.Warn(ctx, "cannot persist observed OSD configuration: ", err)
		}
	}
	desired, err := state.DesiredOSDState(prepare, managed, node.id)
	if err != nil || status.GetAppliedRevision() == desired.Revision {
		return
	}
	if _, err := metadata.ActiveRevision(prepare); err != nil {
		return
	}
	desired.Fence = node.fence
	request, done := context.WithTimeout(ctx, osdControlTimeout)
	defer done()
	if _, err := node.client.ApplyDesiredState(request, desired); err != nil && ctx.Err() == nil {
		observability.Warn(ctx, "OSD desired state rejected at ", node.registration.Endpoint, ": ", err)
	}
}

func (node *osdProbe) observePGs(ctx context.Context, state *cluster.Cluster) {
	query := &msg.OSDStatusRequest{PageSize: 64}
	for ctx.Err() == nil {
		status, err := node.status(ctx, query)
		if err != nil || !status.GetReady() || status.GetStartupId() != node.info.GetStartupId() || status.GetOsdId() != node.id {
			return
		}
		for _, pg := range status.GetPgs() {
			if ctx.Err() != nil {
				return
			}
			shard := pg.GetShardId()
			if int(shard) >= len(status.GetShards()) || !status.GetShards()[shard].GetReady() {
				continue
			}
			if err := state.ObserveImmutableSeal(ctx, node.id, pg); err != nil && ctx.Err() == nil {
				observability.Warn(ctx, "cannot reconcile immutable PG seal: ", err)
			}
			if err := state.ObserveImmutableTargetCompletion(ctx, node.id, pg); err != nil && ctx.Err() == nil {
				observability.Warn(ctx, "cannot reconcile immutable PG target completion: ", err)
			}
			if err := state.ObserveImmutableSourceRetirement(ctx, node.id, pg); err != nil && ctx.Err() == nil {
				observability.Warn(ctx, "cannot reconcile immutable PG source retirement: ", err)
			}
			if err := state.ObservePGMembership(ctx, node.id, pg); err != nil && ctx.Err() == nil {
				observability.Warn(ctx, "cannot reconcile PG membership: ", err)
			}
			if err := state.ObservePGLeader(ctx, node.id, pg); err != nil && ctx.Err() == nil {
				observability.Warn(ctx, "cannot reconcile PG leader: ", err)
			}
		}
		if status.GetNextCursor() == "" {
			return
		}
		query.Cursor = status.GetNextCursor()
		query.ObservationGeneration = status.GetObservationGeneration()
	}
}
