package placement

import (
	"encoding/binary"
	"testing"
)

func TestEncodeMigratedImmutableDecision(t *testing.T) {
	members := []int32{3, 5, 7}
	for _, testcase := range []struct {
		state            immutableDecisionState
		wire             byte
		cleanup, pending []int32
	}{
		{immutableReserved, 1, nil, nil},
		{immutableCommitted, 2, nil, members},
		{immutableDeleting, 3, []int32{5, 7}, []int32{5, 7}},
		{immutableDeleted, 4, nil, nil},
	} {
		decision := immutableDecision{Epoch: 1, Size: 42, Digest: [32]byte{0xab},
			State: testcase.state, PendingDelete: testcase.cleanup}
		encoded, err := encodeMigratedImmutableDecision(decision, 1, members)
		if err != nil {
			t.Fatal(err)
		}
		if len(encoded) != 38+4*len(testcase.pending) || encoded[0] != 2 || encoded[1] != testcase.wire ||
			binary.LittleEndian.Uint32(encoded[2:6]) != decision.Size || encoded[6] != 0xab {
			t.Fatalf("bad migration record for state %d: %x", testcase.state, encoded)
		}
		for index, member := range testcase.pending {
			if got := binary.LittleEndian.Uint32(encoded[38+4*index:]); got != uint32(member) {
				t.Fatalf("pending member: got %d, want %d", got, member)
			}
		}
	}
	for _, decision := range []immutableDecision{
		{Epoch: 2, State: immutableReserved},
		{Epoch: 1, State: 99},
		{Epoch: 1, State: immutableDeleting},
		{Epoch: 1, State: immutableDeleting, PendingDelete: []int32{3, 3}},
		{Epoch: 1, State: immutableDeleting, PendingDelete: []int32{9}},
	} {
		if _, err := encodeMigratedImmutableDecision(decision, 1, members); err == nil {
			t.Fatalf("accepted invalid migration record: %+v", decision)
		}
	}
}
