package immutable

import (
	"context"
	"crypto/sha256"
	"errors"
	"reflect"
	"testing"

	"github.com/gogo/protobuf/proto"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
)

type repairBackend struct {
	states   []int32
	requests []datapb.ImmutableReplicaRequest_Phase
}

func (backend *repairBackend) CallProto(_ context.Context, _, _, _ string, request, response proto.Message) error {
	phase := request.(*datapb.ImmutableReplicaRequest).GetPhase()
	backend.requests = append(backend.requests, phase)
	response.(*datapb.WriteReply).State = backend.states[0]
	backend.states = backend.states[1:]
	return nil
}

func (*repairBackend) Close() error { return nil }

func TestPrepareAttemptsReachableReplicaDespiteMissingEndpoint(t *testing.T) {
	backend := &repairBackend{states: []int32{0}}
	dataRPC := transport.NewDataRPC(backend, nil)
	defer dataRPC.Close()
	targets := []routing.Target{
		{PoolID: 1, PGID: 1, OSDID: 3, Immutable: true},
		{PoolID: 1, PGID: 1, OSDID: 5, Immutable: true,
			Endpoints: []transport.Endpoint{{Transport: transport.TCP, Address: "127.0.0.1", Port: 1}}},
	}
	payload := []byte("replica data")
	err := replicate(context.Background(), dataRPC, targets, 1, "object", payload, sha256.Sum256(payload), uint32(len(payload)))
	if !errors.Is(err, transport.ErrNoEndpoint) {
		t.Fatalf("expected the missing endpoint to be reported, got %v", err)
	}
	if !reflect.DeepEqual(backend.requests, []datapb.ImmutableReplicaRequest_Phase{datapb.ImmutableReplicaRequest_DECISION_PREPARE}) {
		t.Fatalf("reachable replica did not receive prepare: %v", backend.requests)
	}
}
