package routing

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gogoproto "github.com/gogo/protobuf/proto"
	"google.golang.org/grpc"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	datapolicy "omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datatcp"
)

func TestResolveUsesMonitorRPCAndOSDLeaderLookup(t *testing.T) {
	osdListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer osdListener.Close()
	osdDone := make(chan error, 1)
	go func() {
		conn, acceptErr := osdListener.Accept()
		if acceptErr != nil {
			osdDone <- acceptErr
			return
		}
		defer conn.Close()
		seq, service, method, body, readErr := readProtoRequest(conn)
		if readErr != nil {
			osdDone <- readErr
			return
		}
		if service != "osd.rpc_service_osd" || method != "get_leader" {
			osdDone <- fmt.Errorf("unexpected leader request: service=%q method=%q", service, method)
			return
		}
		var request datapb.GetLeaderRequest
		if readErr := gogoproto.Unmarshal(body, &request); readErr != nil {
			osdDone <- readErr
			return
		}
		osdDone <- writeProtoResponse(conn, seq, &datapb.GetLeaderReply{
			State: 0, LeaderId: 1, LeaderPort: 14000, LeaderAddr: []byte("127.0.0.1"),
		})
	}()

	monitorListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer monitorListener.Close()
	monitorServer := grpc.NewServer()
	monitorpb.RegisterMonitorServiceServer(monitorServer, &placementMonitorServer{
		osdPort: uint32(osdListener.Addr().(*net.TCPAddr).Port),
	})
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
	// The leader RPC connection has already closed. A second resolution must
	// reuse the discovered hint instead of requiring another network round trip.
	second, err := client.Resolve(context.Background(), 1, "chunk-2")
	if err != nil || !reflect.DeepEqual(second, target) {
		t.Fatalf("cached target = %+v, %v", second, err)
	}
	monitorServer.Stop()
	<-monitorDone
	if err := <-osdDone; err != nil {
		t.Fatal(err)
	}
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
				Pgs:       map[int32]*monitorpb.PGInfos{1: {Pi: []*monitorpb.PGInfo{{Pgid: 0, Coreindex: 0, Osdid: []int32{1}}}}},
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
	c.maps[1] = cachedMap{c.maps[1].cluster, time.Now().Add(-time.Second)}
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

func TestLeaderHintRespectsExclusionAndPoolInvalidation(t *testing.T) {
	c := &Client{monitors: []string{"unused"}, maps: make(map[uint64]cachedMap), leaders: make(map[pgKey]cachedTarget)}
	target := Target{PoolID: 1, PGID: 0, OSDID: 1, Endpoints: []Endpoint{{TransportTCP, "127.0.0.1", 14000}}}
	c.leaders[pgKey{1, 0}] = cachedTarget{target: target, expires: time.Now().Add(time.Second)}
	c.leaders[pgKey{2, 0}] = cachedTarget{target: Target{PoolID: 2}, expires: time.Now().Add(time.Second)}
	pg := PG{PoolID: 1, ID: 0, Replicas: []int32{1}}
	placement := Placement{poolID: 1, pg: pg}
	if got, err := c.ResolveLeader(context.Background(), placement, nil); err != nil || !reflect.DeepEqual(got, target) {
		t.Fatalf("cached target = %+v, %v", got, err)
	}
	if _, err := c.ResolveLeader(context.Background(), placement, map[int32]struct{}{1: {}}); err == nil {
		t.Fatal("excluded leader hint was reused")
	}
	placement.cluster.OSDMapEpoch++
	if _, err := c.ResolveLeader(context.Background(), placement, nil); err == nil {
		t.Fatal("leader hint from another map was reused")
	}
	c.Invalidate(1)
	if _, ok := c.leaders[pgKey{1, 0}]; ok {
		t.Fatal("failed pool leader retained")
	}
	if _, ok := c.leaders[pgKey{2, 0}]; !ok {
		t.Fatal("unrelated pool hint removed")
	}
	if c.generation != 1 {
		t.Fatal("in-flight discovery was not fenced")
	}
}

func TestCancelledContextDoesNotUseCachedPlacement(t *testing.T) {
	c := &Client{monitors: []string{"unused"}, maps: map[uint64]cachedMap{
		1: {ClusterMap{}, time.Now().Add(time.Second)},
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

func readProtoRequest(conn net.Conn) (uint64, string, string, []byte, error) {
	header := make([]byte, 32)
	if _, err := io.ReadFull(conn, header); err != nil {
		return 0, "", "", nil, err
	}
	if binary.BigEndian.Uint32(header[0:4]) != 0x46525443 || binary.BigEndian.Uint16(header[4:6]) != 1 ||
		binary.BigEndian.Uint16(header[6:8]) != 0 {
		return 0, "", "", nil, fmt.Errorf("invalid protobuf RPC request header")
	}
	seq := binary.BigEndian.Uint64(header[8:16])
	serviceLen := binary.BigEndian.Uint32(header[16:20])
	methodLen := binary.BigEndian.Uint32(header[20:24])
	bodyLen := binary.BigEndian.Uint32(header[24:28])
	service := make([]byte, serviceLen)
	method := make([]byte, methodLen)
	body := make([]byte, bodyLen)
	if _, err := io.ReadFull(conn, service); err != nil {
		return 0, "", "", nil, err
	}
	if _, err := io.ReadFull(conn, method); err != nil {
		return 0, "", "", nil, err
	}
	if _, err := io.ReadFull(conn, body); err != nil {
		return 0, "", "", nil, err
	}
	return seq, string(service), string(method), body, nil
}

func writeProtoResponse(conn net.Conn, seq uint64, message gogoproto.Message) error {
	body, err := gogoproto.Marshal(message)
	if err != nil {
		return err
	}
	header := make([]byte, 32)
	binary.BigEndian.PutUint32(header[0:4], 0x46525443)
	binary.BigEndian.PutUint16(header[4:6], 1)
	binary.BigEndian.PutUint16(header[6:8], 1)
	binary.BigEndian.PutUint64(header[8:16], seq)
	binary.BigEndian.PutUint32(header[24:28], uint32(len(body)))
	if _, err := conn.Write(header); err != nil {
		return err
	}
	_, err = conn.Write(body)
	return err
}

func TestNormalizeMonitorAddress(t *testing.T) {
	if got := normalizeMonitorAddress("monitor1"); got != "monitor1:3333" {
		t.Fatalf("normalized monitor = %q", got)
	}
	if got := normalizeMonitorAddress("127.0.0.1:4444"); got != "127.0.0.1:4444" {
		t.Fatalf("normalized monitor = %q", got)
	}
}
