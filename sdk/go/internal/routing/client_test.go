package routing

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	datapolicy "omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datatcp"
)

func TestResolveUsesOnlyMonitorRPC(t *testing.T) {
	monitorListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer monitorListener.Close()
	monitorServer := grpc.NewServer()
	fixture := &placementMonitorServer{osdPort: 14000}
	monitorpb.RegisterMonitorServiceServer(monitorServer, fixture)
	monitorDone := make(chan struct{})
	go func() {
		_ = monitorServer.Serve(monitorListener)
		close(monitorDone)
	}()

	client, err := New([]string{monitorListener.Addr().String()}, datapolicy.NewDataRPC(datatcp.New(time.Second, time.Second, 0), nil))
	if err != nil {
		t.Fatal(err)
	}
	target, err := client.Resolve(context.Background(), 1, "chunk-1")
	if err != nil {
		t.Fatal(err)
	}
	if target.PGID != 0 || target.OSDID != 1 || len(target.Endpoints) != 1 || target.Endpoints[0] != (Endpoint{TransportTCP, "127.0.0.1", 14000}) {
		t.Fatalf("target = %+v", target)
	}
	second, err := client.Resolve(context.Background(), 1, "chunk-2")
	if err != nil || !reflect.DeepEqual(second, target) || atomic.LoadInt32(&fixture.calls) != 1 {
		t.Fatalf("cached target = %+v, %v", second, err)
	}
	monitorServer.Stop()
	<-monitorDone
}

func TestContainsReplica(t *testing.T) {
	if !containsReplica([]int32{1, 2, 3}, 2) {
		t.Fatal("containsReplica returned false for a member")
	}
	if containsReplica([]int32{1, 2, 3}, 9) {
		t.Fatal("containsReplica returned true for a non-member")
	}
}

type placementMonitorServer struct {
	monitorpb.UnimplementedMonitorServiceServer
	osdPort uint32
	calls   int32
}

func (s *placementMonitorServer) Handle(_ context.Context, request *monitorpb.Request) (*monitorpb.Response, error) {
	atomic.AddInt32(&s.calls, 1)
	clusterRequest := request.GetGetClusterMapRequest()
	if clusterRequest == nil || clusterRequest.GetGpmRequest().GetPoolVersions()[1] != -1 {
		return nil, fmt.Errorf("unexpected cluster map request")
	}
	return &monitorpb.Response{Union: &monitorpb.Response_GetClusterMapResponse{
		GetClusterMapResponse: &monitorpb.GetClusterMapResponse{
			GomResponse: &monitorpb.GetOsdMapResponse{
				Errorcode: monitorpb.OsdMapErrorCode_ok,
				Osds: []*monitorpb.OsdDynamicInfo{{
					Osdid: 1, Address: "127.0.0.1", Isin: true, Isup: true,
					ShardedPorts: map[uint32]*monitorpb.ShardCore{0: {Port: s.osdPort}},
				}},
			},
			GpmResponse: &monitorpb.GetPgMapResponse{
				Errorcode: map[int32]monitorpb.GetPgMapErrorCode{1: monitorpb.GetPgMapErrorCode_pgMapGetOk},
				Pgs:       map[int32]*monitorpb.PGInfos{1: {Pi: []*monitorpb.PGInfo{{Pgid: 0, Coreindex: 0, Osdid: []int32{1}, ObservedLeaderId: 1, ObservedLeaderTerm: 1}}}},
			},
		},
	}}, nil
}

func TestClusterMapRefreshDoesNotReplaceNewerTopology(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	fixture := &placementMonitorServer{osdPort: 14000}
	monitorpb.RegisterMonitorServiceServer(server, fixture)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	tcp := datatcp.New(time.Second, time.Second, 0)
	t.Cleanup(func() { tcp.Close() })
	client, err := New([]string{listener.Addr().String()}, datapolicy.NewDataRPC(tcp, nil))
	if err != nil {
		t.Fatal(err)
	}
	newer := ClusterMap{PGMapEpoch: 5, OSDMapEpoch: 7}
	client.maps = map[uint64]cachedMap{1: {cluster: newer}}
	result, err := client.clusterMap(context.Background(), 1)
	if err != nil || atomic.LoadInt32(&fixture.calls) != 1 || !reflect.DeepEqual(result, newer) ||
		!reflect.DeepEqual(client.maps[1].cluster, newer) || !client.maps[1].expires.IsZero() {
		t.Fatalf("older response replaced or renewed newer topology: %+v, %v", result, err)
	}
}

func TestClusterMapDiscardsResponseCrossingInvalidation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tcp := datatcp.New(time.Second, time.Second, 0)
	t.Cleanup(func() { tcp.Close() })
	client, err := New([]string{listener.Addr().String()}, datapolicy.NewDataRPC(tcp, nil))
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, request interface{}, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		response, err := handler(ctx, request)
		if calls.Add(1) == 1 {
			client.Invalidate(1)
		}
		return response, err
	}))
	monitorpb.RegisterMonitorServiceServer(server, &placementMonitorServer{osdPort: 14000})
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	if cluster, err := client.clusterMap(context.Background(), 1); !datapolicy.ShouldRetry(err) {
		t.Fatalf("expected retryable invalidation, got map %+v, error %v", cluster, err)
	}
	if cluster, err := client.clusterMap(context.Background(), 1); err != nil || len(cluster.OSDs) == 0 || calls.Load() != 2 {
		t.Fatalf("fresh map was not fetched: %+v, %v (%d calls)", cluster, err, calls.Load())
	}
}

func TestClusterMapCacheExpiryAndInvalidation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	fixture := &placementMonitorServer{osdPort: 14000}
	monitorpb.RegisterMonitorServiceServer(server, fixture)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	transport := datatcp.New(time.Second, time.Second, 0)
	t.Cleanup(func() { transport.Close() })
	c, err := New([]string{listener.Addr().String()}, datapolicy.NewDataRPC(transport, nil))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.clusterMap(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.clusterMap(context.Background(), 1); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if got := atomic.LoadInt32(&fixture.calls); got != 1 {
		t.Fatalf("warm cache fetched %d times", got)
	}
	c.mu.Lock()
	c.maps[1] = cachedMap{cluster: c.maps[1].cluster, expires: time.Now().Add(-time.Second)}
	c.mu.Unlock()
	if _, err := c.clusterMap(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	if got := atomic.LoadInt32(&fixture.calls); got != 2 {
		t.Fatalf("expired map did not refresh: %d", got)
	}
	c.Invalidate(1)
	if _, err := c.clusterMap(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	if got := atomic.LoadInt32(&fixture.calls); got != 3 {
		t.Fatalf("invalidated map did not refresh: %d", got)
	}
}

func TestResolveObservedLeaderUsesOwningShard(t *testing.T) {
	client := &Client{transport: datapolicy.NewDataRPC(datatcp.New(time.Second, time.Second, 0), nil)}
	endpoint := Endpoint{TransportTCP, "127.0.0.1", 14001}
	placement := Placement{
		poolID: 1,
		pg:     PG{ID: 2, ShardID: 1, Replicas: []int32{7, 8}, ObservedLeaderID: 8, ObservedLeaderTerm: 3},
		cluster: ClusterMap{OSDs: map[int32]OSD{
			8: {Up: true, In: true, Address: endpoint.Address,
				Shards: map[uint32]Shard{0: {LegacyPort: 14000}, 1: {LegacyPort: endpoint.Port}}},
		}},
	}
	got, err := client.ResolveLeader(context.Background(), placement)
	if err != nil || got.OSDID != 8 || !reflect.DeepEqual(got.Endpoints, []Endpoint{endpoint}) {
		t.Fatalf("observed leader target = %+v, %v", got, err)
	}
	for _, pg := range []PG{
		{ID: 2, ShardID: 1, Replicas: []int32{7, 8}, ObservedLeaderID: 8},
		{ID: 2, ShardID: 1, Replicas: []int32{7}, ObservedLeaderID: 8, ObservedLeaderTerm: 3},
	} {
		withoutLeader := placement
		withoutLeader.pg = pg
		if _, err := client.ResolveLeader(context.Background(), withoutLeader); !datapolicy.ShouldRetry(err) {
			t.Fatalf("expected retryable routing failure for %+v, got %v", pg, err)
		}
	}
	delete(placement.cluster.OSDs[8].Shards, 1)
	if _, err := client.ResolveLeader(context.Background(), placement); err == nil {
		t.Fatal("missing owner endpoint fell back to another shard")
	}
}

func TestCancelledContextDoesNotUseCachedPlacement(t *testing.T) {
	c := &Client{monitors: []string{"unused"}, maps: map[uint64]cachedMap{
		1: {expires: time.Now().Add(time.Second)},
	}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.clusterMap(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("cached map: %v", err)
	}
	if _, err := c.Resolve(ctx, 1, "chunk"); !errors.Is(err, context.Canceled) {
		t.Fatalf("resolve: %v", err)
	}
	if _, err := c.ListPGs(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("list: %v", err)
	}
}

func TestNormalizeMonitorAddress(t *testing.T) {
	if got := normalizeMonitorAddress("monitor1"); got != "monitor1:3333" {
		t.Fatalf("normalized monitor = %q", got)
	}
	if got := normalizeMonitorAddress("127.0.0.1:4444"); got != "127.0.0.1:4444" {
		t.Fatalf("normalized monitor = %q", got)
	}
}
