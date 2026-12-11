package routing

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datatcp"
)

type decisionMonitor struct {
	monitorpb.UnimplementedMonitorServiceServer
}

func (decisionMonitor) Handle(_ context.Context, request *monitorpb.Request) (*monitorpb.Response, error) {
	query := request.GetImmutableDecisionQuery()
	if query == nil || query.GetPoolId() != 1 || query.GetPgId() != 2 || query.GetPlacementEpoch() != 7 {
		return nil, fmt.Errorf("unexpected decision query: %+v", query)
	}
	decision := &monitorpb.ImmutableDecisionResult{State: monitorpb.ImmutableDecisionResult_COMMITTED, PlacementEpoch: 7, Sha256: make([]byte, 32)}
	switch string(query.GetObjectId()) {
	case "committed":
	case "missing":
		decision = &monitorpb.ImmutableDecisionResult{}
	case "stale":
		decision.PlacementEpoch--
	case "short digest":
		decision.Sha256 = []byte{1}
	case "unknown state":
		decision.State = monitorpb.ImmutableDecisionResult_State(99)
	case "missing result":
		return &monitorpb.Response{}, nil
	default:
		return nil, fmt.Errorf("unexpected object %q", query.GetObjectId())
	}
	return &monitorpb.Response{Union: &monitorpb.Response_ImmutableDecisionResult{ImmutableDecisionResult: decision}}, nil
}

func TestQueryImmutableDecisionValidatesMonitorResponse(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	monitorpb.RegisterMonitorServiceServer(server, decisionMonitor{})
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	tcp := datatcp.New(time.Second, time.Second, 0)
	t.Cleanup(func() { tcp.Close() })
	client, err := New([]string{listener.Addr().String()}, transport.NewDataRPC(tcp, nil))
	if err != nil {
		t.Fatal(err)
	}
	for object, state := range map[string]monitorpb.ImmutableDecisionResult_State{
		"committed": monitorpb.ImmutableDecisionResult_COMMITTED,
		"missing": monitorpb.ImmutableDecisionResult_MISSING,
	} {
		decision, err := client.QueryImmutableDecision(context.Background(), 1, 2, 7, object)
		if err != nil || decision == nil || decision.GetState() != state {
			t.Fatalf("query %q = %+v, %v; want state %v", object, decision, err, state)
		}
	}
	for _, object := range []string{"stale", "short digest", "unknown state", "missing result"} {
		if decision, err := client.QueryImmutableDecision(context.Background(), 1, 2, 7, object); err == nil || decision != nil {
			t.Fatalf("query %q accepted invalid response: %+v, %v", object, decision, err)
		}
	}
}
