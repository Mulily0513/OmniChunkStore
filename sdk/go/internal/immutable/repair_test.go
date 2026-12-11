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
	err := Prepare(context.Background(), dataRPC, targets, 1, "object", []byte("replica data"))
	if !errors.Is(err, transport.ErrNoEndpoint) {
		t.Fatalf("expected the missing endpoint to be reported, got %v", err)
	}
	if !reflect.DeepEqual(backend.requests, []datapb.ImmutableReplicaRequest_Phase{datapb.ImmutableReplicaRequest_CLIENT_PREPARE}) {
		t.Fatalf("reachable replica did not receive prepare: %v", backend.requests)
	}
}

func TestMatchesCommittedRead(t *testing.T) {
	payload := []byte("abcdef")
	digest := sha256.Sum256(payload)
	for _, test := range []struct {
		offset, length uint32
		body           string
		want           bool
	}{
		{1, 3, "bcd", true},
		{1, 3, "bc", false},
		{1, 3, "", false},
		{4, 8, "ef", true},
		{6, 8, "", true},
		{^uint32(0), ^uint32(0), "", true},
	} {
		if got := MatchesCommittedRead(payload, digest[:], uint32(len(payload)), test.offset, test.length, []byte(test.body)); got != test.want {
			t.Errorf("offset=%d length=%d body=%q: got %t, want %t", test.offset, test.length, test.body, got, test.want)
		}
	}
	if MatchesCommittedRead([]byte("ABCDEF"), digest[:], 6, 0, 3, []byte("ABC")) {
		t.Fatal("accepted a different committed digest")
	}
}

func TestRepairPrimaryStopsAtDeletionFence(t *testing.T) {
	for _, states := range [][]int32{{-2, -116}, {-2, 0, -22}} {
		backend := &repairBackend{states: states}
		dataRPC := transport.NewDataRPC(backend, nil)
		primary := routing.Target{PoolID: 1, PGID: 1, OSDID: 3, Immutable: true,
			Endpoints: []transport.Endpoint{{Transport: transport.TCP, Address: "127.0.0.1", Port: 1}}}
		err := RepairPrimary(context.Background(), dataRPC, primary, 1, "object", []byte("verified data"))
		dataRPC.Close()
		if err == nil {
			t.Fatalf("repair succeeded despite the deletion fence: %v", states)
		}
		want := []datapb.ImmutableReplicaRequest_Phase{
			datapb.ImmutableReplicaRequest_CLIENT_PUBLISH,
			datapb.ImmutableReplicaRequest_CLIENT_PREPARE,
		}
		if len(states) == 3 {
			want = append(want, datapb.ImmutableReplicaRequest_CLIENT_PUBLISH)
		}
		if !reflect.DeepEqual(backend.requests, want) {
			t.Fatalf("repair phases = %v; want %v", backend.requests, want)
		}
	}
}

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
