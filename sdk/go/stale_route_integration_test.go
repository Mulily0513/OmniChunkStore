//go:build integration

package omnistore

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type staleRouteMonitor struct {
	upstream monitorpb.MonitorServiceClient
	maps     uint32
}

func (relay *staleRouteMonitor) Handle(ctx context.Context, request *monitorpb.Request) (*monitorpb.Response, error) {
	reply, err := relay.upstream.Handle(ctx, request)
	if err != nil || request.GetGetClusterMapRequest() == nil {
		return reply, err
	}
	if atomic.AddUint32(&relay.maps, 1) != 1 {
		return reply, nil
	}
	osds := reply.GetGetClusterMapResponse().GetGomResponse().GetOsds()
	if len(osds) == 0 {
		return nil, status.Error(codes.FailedPrecondition, "fixture returned no OSDs")
	}
	for _, osd := range osds {
		ports := osd.GetShardedPorts()
		if len(ports) != 2 || ports[0] == nil || ports[1] == nil {
			return nil, status.Error(codes.FailedPrecondition, "fixture requires two Shards per OSD")
		}
		ports[0], ports[1] = ports[1], ports[0]
	}
	return reply, nil
}

func TestLiveMutableStaleShardRefresh(t *testing.T) {
	monitor := os.Getenv("OMNISTORE_TEST_STALE_ROUTE_MONITOR")
	if monitor == "" {
		t.Skip("requires the two-shard node launcher integration test")
	}
	upstream, err := grpc.Dial(monitor, grpc.WithInsecure())
	if err != nil {
		t.Fatal(err)
	}
	defer upstream.Close()
	ref := ChunkRef{PoolID: 1, ChunkID: "route-b"}
	want := bytes.Repeat([]byte(ref.ChunkID), 512)
	for _, scenario := range []struct {
		name    string
		retries int
		write   bool
	}{
		{name: "no-retry"},
		{name: "read", retries: 1},
		{name: "write", retries: 1, write: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			relay := &staleRouteMonitor{upstream: monitorpb.NewMonitorServiceClient(upstream)}
			server := grpc.NewServer()
			monitorpb.RegisterMonitorServiceServer(server, relay)
			go server.Serve(listener)
			defer server.Stop()
			api, err := New(Config{Monitors: []string{listener.Addr().String()}, DataTransport: "tcp", MaxRetries: scenario.retries})
			if err != nil {
				t.Fatal(err)
			}
			defer api.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			checkMaps := func() {
				t.Helper()
				if maps := atomic.LoadUint32(&relay.maps); maps != uint32(1+scenario.retries) {
					t.Fatalf("Monitor returned %d placement snapshots, want %d", maps, 1+scenario.retries)
				}
			}
			if scenario.write {
				marker := []byte("stale-shard-refresh")
				if n, err := api.WriteAt(ctx, ref, uint32(len(want)), marker); err != nil || n != len(marker) {
					t.Fatalf("write after stale route: n=%d err=%v", n, err)
				}
				checkMaps()
				wantWithMarker := append(append([]byte(nil), want...), marker...)
				got := make([]byte, len(wantWithMarker))
				if n, err := api.ReadAt(ctx, ref, 0, got); err != nil || n != len(got) || !bytes.Equal(got, wantWithMarker) {
					t.Fatalf("read after write: n=%d err=%v matches=%t", n, err, bytes.Equal(got, wantWithMarker))
				}
				return
			}
			got := make([]byte, len(want))
			n, err := api.ReadAt(ctx, ref, 0, got)
			if scenario.retries == 0 {
				if n != 0 || !errors.Is(err, ErrUnavailable) {
					t.Fatalf("wrong Shard only: n=%d err=%v", n, err)
				}
			} else if err != nil || n != len(want) || !bytes.Equal(got, want) {
				t.Fatalf("read after stale route: n=%d err=%v matches=%t", n, err, bytes.Equal(got, want))
			}
			checkMaps()
		})
	}
}
