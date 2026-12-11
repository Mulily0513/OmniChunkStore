package immutable

import (
	"context"
	"crypto/sha256"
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

func TestRepairOnlyOnMissingCommittedReplica(t *testing.T) {
	publish, prepare := datapb.ImmutableReplicaRequest_CLIENT_PUBLISH, datapb.ImmutableReplicaRequest_CLIENT_PREPARE
	for _, test := range []struct {
		name      string
		states    []int32
		phases    []datapb.ImmutableReplicaRequest_Phase
		wantError bool
	}{
		{"present", []int32{0}, []datapb.ImmutableReplicaRequest_Phase{publish}, false},
		{"missing", []int32{-2, 0, 0}, []datapb.ImmutableReplicaRequest_Phase{publish, prepare, publish}, false},
		{"deleted", []int32{-116}, []datapb.ImmutableReplicaRequest_Phase{publish}, true},
		{"deleted before prepare", []int32{-2, -116}, []datapb.ImmutableReplicaRequest_Phase{publish, prepare}, true},
		{"deleted before republish", []int32{-2, 0, -22}, []datapb.ImmutableReplicaRequest_Phase{publish, prepare, publish}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			backend := &repairBackend{states: test.states}
			targets := []routing.Target{{PoolID: 1, PGID: 1, OSDID: 1, Immutable: true,
				Endpoints: []transport.Endpoint{{Transport: transport.TCP, Address: "127.0.0.1", Port: 1}}}}
			payload := []byte("committed data")
			err := replicateWithRepair(context.Background(), transport.NewDataRPC(backend, nil), targets, 1,
				"object", payload, sha256.Sum256(payload), uint32(len(payload)), publish, true)
			if (err != nil) != test.wantError || !reflect.DeepEqual(backend.requests, test.phases) {
				t.Fatalf("phases = %v, err = %v; want phases %v, error=%t", backend.requests, err, test.phases, test.wantError)
			}
		})
	}
}
