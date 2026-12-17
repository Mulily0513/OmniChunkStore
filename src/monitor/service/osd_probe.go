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
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
)

const osdProbeWorkers = 16

// ProbeOSDManagement runs only within a leadership term. A worker has one
// bounded RPC in flight and the next scan waits for the preceding scan to drain.
func ProbeOSDManagement(ctx context.Context, state *cluster.Cluster, metadata *etcdapi.EtcdClient) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		probeOSDManagementOnce(ctx, state, metadata)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func probeOSDManagementOnce(ctx context.Context, state *cluster.Cluster, metadata *etcdapi.EtcdClient) {
	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	nodes, err := state.OSDManagementRegistrations(readCtx)
	cancel()
	if err != nil {
		if ctx.Err() == nil {
			observability.Warn(ctx, "cannot read OSD management registrations: ", err)
		}
		return
	}
	var workers sync.WaitGroup
	jobs := make(chan msg.OSDManagementRegistration)
	for i := 0; i < len(nodes) && i < osdProbeWorkers; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for node := range jobs {
				probeOSDIdentity(ctx, state, metadata, node)
			}
		}()
	}
	defer workers.Wait()
	defer close(jobs)
	for _, node := range nodes {
		select {
		case <-ctx.Done():
			return
		case jobs <- node:
		}
	}
}

func probeOSDIdentity(ctx context.Context, state *cluster.Cluster, metadata *etcdapi.EtcdClient, node msg.OSDManagementRegistration) {
	request, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(request, node.Endpoint, grpc.WithInsecure())
	if err != nil {
		return
	}
	defer conn.Close()
	client := msg.NewOSDControlServiceClient(conn)
	info, err := client.GetInfo(request, &msg.OSDInfoRequest{})
	if err != nil {
		return
	}
	actual, err := uuid.Parse(info.GetUuid())
	if err != nil || actual.String() != node.Uuid || info.GetStartupId() == "" {
		observability.Warn(ctx, "OSD management identity mismatch at ", node.Endpoint)
		return
	}
	id, code := state.ProcessApplyIDMessage(request, node.Uuid)
	if code != msg.ApplyIDErrorCode_ApplyIdOk || metadata == nil {
		return
	}
	managed := settings.New(metadata)
	config, err := managed.Dump(request)
	if err != nil {
		return
	}
	effective, err := config.Effective(fmt.Sprintf("osd.%d", id))
	if err != nil {
		return
	}
	revision, err := metadata.ActiveRevision(request)
	if err != nil {
		return
	}
	fence := &msg.OSDControlFence{
		LeaderRevision: uint64(revision), OsdUuid: node.Uuid, StartupId: info.GetStartupId(),
	}
	_, err = client.Initialize(request, &msg.InitializeOSDRequest{
		Fence: fence,
		OsdId: int32(id), Config: &msg.ConfigResponse{Revision: effective.Revision, Values: effective.Values},
	})
	if err != nil {
		if ctx.Err() == nil {
			observability.Warn(ctx, "OSD initialization failed at ", node.Endpoint, ": ", err)
		}
		return
	}
	status, err := client.GetStatus(request, &msg.OSDStatusRequest{PageSize: 64})
	if err != nil || !state.ObserveOSDReady(request, int32(id), info, status) {
		return
	}
	state.ObserveOSDIO(node.Uuid, status, time.Now())
	if config := status.GetConfigStatus(); config != nil && config.GetInstance() == fmt.Sprintf("osd.%d", id) {
		if err := managed.Report(request, *config); err != nil && request.Err() == nil {
			observability.Warn(ctx, "cannot persist observed OSD configuration: ", err)
		}
	}
	desired, err := state.DesiredOSDState(request, managed, int32(id))
	if err != nil {
		return
	}
	if _, err := metadata.ActiveRevision(request); err != nil {
		return
	}
	desired.Fence = fence
	if _, err := client.ApplyDesiredState(request, desired); err != nil && ctx.Err() == nil {
		observability.Warn(ctx, "OSD desired state rejected at ", node.Endpoint, ": ", err)
	}
	for {
		for _, pg := range status.GetPgs() {
			shard := pg.GetShardId()
			if int(shard) >= len(status.GetShards()) || !status.GetShards()[shard].GetReady() {
				continue
			}
			if err := state.ObservePGMembership(request, int32(id), pg); err != nil && request.Err() == nil {
				observability.Warn(ctx, "cannot reconcile PG membership: ", err)
			}
			if err := state.ObservePGLeader(request, int32(id), pg); err != nil && request.Err() == nil {
				observability.Warn(ctx, "cannot reconcile PG leader: ", err)
			}
		}
		if status.GetNextCursor() == "" {
			break
		}
		status, err = client.GetStatus(request, &msg.OSDStatusRequest{
			PageSize: 64, Cursor: status.GetNextCursor(), ObservationGeneration: status.GetObservationGeneration(),
		})
		if err != nil || !status.GetReady() || status.GetStartupId() != info.GetStartupId() || status.GetOsdId() != int32(id) {
			break
		}
	}
}
