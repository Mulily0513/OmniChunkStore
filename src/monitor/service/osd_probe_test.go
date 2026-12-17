// SPDX-License-Identifier: MulanPSL-2.0
package service

import (
	"context"
	"monitor/cluster"
	"monitor/metadata"
	msg "monitor/transport/protocol/generated"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coreos/etcd/embed"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type inventoryServer struct {
	msg.UnimplementedOSDControlServiceServer
	id          uuid.UUID
	initialized chan *msg.InitializeOSDRequest
}

func (s inventoryServer) GetInfo(context.Context, *msg.OSDInfoRequest) (*msg.OSDInfoReply, error) {
	return &msg.OSDInfoReply{Uuid: s.id.String(), StartupId: "current-process"}, nil
}

func (s inventoryServer) Initialize(_ context.Context, req *msg.InitializeOSDRequest) (*msg.OSDControlAck, error) {
	s.initialized <- req
	return &msg.OSDControlAck{AcceptedRevision: req.GetConfig().GetRevision()}, nil
}

func TestProbeAllocatesOnlyMatchingIdentity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	config := embed.NewConfig()
	config.Dir = t.TempDir()
	config.LCUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	config.LPUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	etcd, err := embed.StartEtcd(config)
	if err != nil {
		t.Fatal(err)
	}
	defer etcd.Close()
	select {
	case <-etcd.Server.ReadyNotify():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	store, err := metadata.NewEtcdClient([]string{etcd.Clients[0].Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	lease, err := store.Grant(ctx, 30)
	if err != nil {
		t.Fatal(err)
	}
	const electionKey = "/test/osd-probe/leader"
	revision, err := store.AcquireLeaseKey(ctx, electionKey, "test", lease)
	if err != nil || revision < 1 {
		t.Fatalf("acquire leader term: revision %d, %v", revision, err)
	}
	term := store.WithFence(electionKey, revision)
	state := cluster.New(term, nil)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	actual := uuid.New()
	calls := make(chan *msg.InitializeOSDRequest, 4)
	msg.RegisterOSDControlServiceServer(server, &inventoryServer{id: actual, initialized: calls})
	go server.Serve(listener)
	defer server.Stop()
	address := listener.Addr().String()
	nodes := make(map[string]*osdProbe)
	defer func() {
		for _, node := range nodes {
			node.conn.Close()
		}
	}()
	probe := func(id uuid.UUID) {
		refreshOSDProbes(ctx, state, nodes)
		node := nodes[id.String()]
		if node == nil {
			t.Fatal("missing probe for registered OSD")
		}
		node.probe(ctx, state, term)
	}

	unexpected := uuid.New()
	if err := state.RegisterOSDManagement(ctx, unexpected, address); err != nil {
		t.Fatal(err)
	}
	probe(unexpected)
	if _, err := store.Get(ctx, cluster.ConfigOSDMapKey); err != metadata.ErrorKeyNotFound {
		t.Fatalf("unexpected OSD map after identity mismatch: %v", err)
	}

	if err := state.RegisterOSDManagement(ctx, unexpected, "127.0.0.1:1"); err != nil {
		t.Fatal(err)
	}
	if err := state.RegisterOSDManagement(ctx, actual, address); err != nil {
		t.Fatal(err)
	}

	probe(actual)
	first, err := store.Get(ctx, cluster.ConfigOSDMapKey)
	if err != nil {
		t.Fatal(err)
	}
	connection := nodes[actual.String()].conn
	probe(actual)
	if nodes[actual.String()].conn != connection || len(calls) != 1 {
		t.Fatal("unchanged registration did not reuse its connection and initialization")
	}
	if recovered, err := store.Get(ctx, cluster.ConfigOSDMapKey); err != nil || recovered != first {
		t.Fatalf("repeated inventory probe changed identity: %q, %v", recovered, err)
	}
	req := <-calls
	fence := req.GetFence()
	if req.GetOsdId() < 0 || fence.GetOsdUuid() != actual.String() || fence.GetStartupId() != "current-process" ||
		fence.GetLeaderRevision() != uint64(revision) || len(req.GetConfig().GetValues()) == 0 {
		t.Fatalf("unexpected initialization request: %+v", req)
	}
	if err := store.Delete(ctx, electionKey); err != nil {
		t.Fatal(err)
	}
	nodes[actual.String()].fence = nil
	probe(actual)
	if len(calls) != 0 {
		t.Fatal("expired leader sent Initialize")
	}
}

func TestLiveOSDManagementInventory(t *testing.T) {
	endpoint := os.Getenv("OMNISTORE_OSD_MANAGEMENT_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires an OSD launched by the node integration fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(ctx, endpoint, grpc.WithInsecure())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := msg.NewOSDControlServiceClient(conn)
	info, err := client.GetInfo(ctx, &msg.OSDInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := uuid.Parse(info.GetUuid()); err != nil {
		t.Fatalf("OSD did not expose its persisted UUID: %v", err)
	}
	if _, err := uuid.Parse(info.GetStartupId()); err != nil {
		t.Fatalf("OSD did not expose its startup ID: %v", err)
	}
	if info.GetDeviceBytes() == 0 || info.GetShardCount() == 0 ||
		len(info.GetEndpoints()) != int(info.GetShardCount()) {
		t.Fatalf("incomplete OSD inventory: %+v", info)
	}
	wantRevision := int64(-1)
	if raw := os.Getenv("OMNISTORE_OSD_CONFIG_REVISION"); raw != "" {
		wantRevision, err = strconv.ParseInt(raw, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
	}
	for {
		status, err := client.GetStatus(ctx, &msg.OSDStatusRequest{})
		if err != nil || status.GetOsdId() <= 0 || status.GetStartupId() != info.GetStartupId() {
			t.Fatalf("OSD readiness does not match its inventory: %+v, %v", status, err)
		}
		if status.GetReady() && (wantRevision < 0 ||
			(status.GetAppliedConfigRevision() == wantRevision && status.GetAppliedRevision() >= wantRevision)) {
			if len(status.GetShards()) != int(info.GetShardCount()) {
				t.Fatalf("incomplete shard observations: %+v", status)
			}
			for _, shard := range status.GetShards() {
				if !shard.GetReady() || shard.GetProgress() == 0 {
					t.Fatalf("shard did not report progress: %+v", shard)
				}
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestLiveStalledShard(t *testing.T) {
	endpoint := os.Getenv("OMNISTORE_OSD_STALLED_SHARD_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires an isolated OSD with its second reactor stopped")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(ctx, endpoint, grpc.WithInsecure())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := msg.NewOSDControlServiceClient(conn)
	var lastHealthyProgress, stalledProgress uint64
	for {
		reply, err := client.GetStatus(ctx, &msg.OSDStatusRequest{})
		if err != nil {
			t.Fatal(err)
		}
		shards := reply.GetShards()
		if len(shards) != 2 || shards[0].GetShardId() != 0 || shards[1].GetShardId() != 1 || !shards[0].GetReady() {
			t.Fatalf("unexpected status while second reactor is stopped: %v", reply)
		}
		if !shards[1].GetReady() {
			if reply.GetReady() || reply.GetCumulativeIo() != nil || shards[1].GetProgress() == 0 {
				t.Fatalf("stalled shard produced a ready or incomplete sample: %v", reply)
			}
			if lastHealthyProgress == 0 {
				lastHealthyProgress, stalledProgress = shards[0].GetProgress(), shards[1].GetProgress()
			} else if shards[1].GetProgress() != stalledProgress {
				t.Fatalf("stalled reactor unexpectedly progressed: %v", reply)
			} else if shards[0].GetProgress() > lastHealthyProgress {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("did not observe a stalled shard alongside healthy progress: %v", reply)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func TestLiveOSDManagementCumulativeIO(t *testing.T) {
	endpoints := os.Getenv("OMNISTORE_OSD_IO_ENDPOINTS")
	if endpoints == "" {
		t.Skip("requires two OSDs with the node launcher's write/read workload")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var clients []msg.OSDControlServiceClient
	for _, endpoint := range strings.Split(endpoints, ",") {
		conn, err := grpc.DialContext(ctx, endpoint, grpc.WithInsecure())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		clients = append(clients, msg.NewOSDControlServiceClient(conn))
	}
	for {
		var readOps, writeOps, readBytes, writeBytes uint64
		for _, client := range clients {
			status, err := client.GetStatus(ctx, &msg.OSDStatusRequest{})
			if err != nil || !status.GetReady() || status.GetCumulativeIo() == nil {
				t.Fatalf("OSD did not publish cumulative I/O: %v, %v", status, err)
			}
			io := status.GetCumulativeIo()
			readOps += io.GetReadIos()
			writeOps += io.GetWriteIos()
			readBytes += io.GetReadBytes()
			writeBytes += io.GetWriteBytes()
		}
		const expectedBytes = uint64(512 * (len("route-a") + len("route-b")))
		if readOps == 2 && writeOps == 2 && readBytes == expectedBytes && writeBytes == expectedBytes {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("unexpected cumulative I/O: read=%d/%d write=%d/%d (ops/bytes)", readOps, readBytes, writeOps, writeBytes)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func TestLiveImmutablePGObservations(t *testing.T) {
	endpoints := os.Getenv("OMNISTORE_IMMUTABLE_OBSERVATION_ENDPOINTS")
	if endpoints == "" {
		t.Skip("requires an isolated three-replica two-Shard Immutable pool")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatalf("invalid Immutable test pool %d: %v", pool, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, endpoint := range strings.Split(endpoints, ",") {
		conn, err := grpc.DialContext(ctx, endpoint, grpc.WithInsecure())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		client := msg.NewOSDControlServiceClient(conn)
		for {
			shards := make(map[uint32]bool)
			request := &msg.OSDStatusRequest{PageSize: 1}
			for {
				reply, err := client.GetStatus(ctx, request)
				if status.Code(err) == codes.Aborted {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				for _, pg := range reply.GetPgs() {
					if pg.GetPoolId() == pool && pg.GetState() == msg.OSDObservedPGState_OSD_PG_ACTIVE {
						if pg.GetMode() != msg.PoolMode_IMMUTABLE || pg.GetLeaderId() != -1 ||
							len(pg.GetMembers()) != 3 || pg.GetAppliedRevision() < 1 {
							t.Fatalf("invalid local Immutable observation: %+v", pg)
						}
						shards[pg.GetShardId()] = true
					}
				}
				request.Cursor = reply.GetNextCursor()
				request.ObservationGeneration = reply.GetObservationGeneration()
				if request.Cursor == "" {
					break
				}
			}
			if len(shards) == 2 && shards[0] && shards[1] && request.Cursor == "" {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("incomplete Immutable observations from %s: %v", endpoint, shards)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
}
