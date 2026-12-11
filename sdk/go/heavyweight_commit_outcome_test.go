package omnistore

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type lostCommitProxy struct {
	upstream monitorpb.MonitorServiceClient
	object   string
	address  string
	lost     atomic.Int32
}

func (proxy *lostCommitProxy) Handle(ctx context.Context, request *monitorpb.Request) (*monitorpb.Response, error) {
	reply, err := proxy.upstream.Handle(ctx, request)
	if err == nil && string(request.GetImmutableCommitRequest().GetQuery().GetObjectId()) == proxy.object &&
		reply.GetImmutableDecisionResult().GetState() == monitorpb.ImmutableDecisionResult_COMMITTED {
		proxy.lost.Add(1)
		return nil, status.Error(codes.Unavailable, "test discarded durable commit reply")
	}
	return reply, err
}

func startLostCommitProxy(t *testing.T, upstream, object string) *lostCommitProxy {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(ctx, upstream, grpc.WithInsecure(), grpc.WithBlock())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	proxy := &lostCommitProxy{upstream: monitorpb.NewMonitorServiceClient(conn), object: object, address: listener.Addr().String()}
	server := grpc.NewServer()
	monitorpb.RegisterMonitorServiceServer(server, proxy)
	t.Cleanup(server.Stop)
	go server.Serve(listener)
	return proxy
}
