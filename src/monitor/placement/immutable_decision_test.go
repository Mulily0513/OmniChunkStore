package placement

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestImmutableDecisionPersistsMissingMembers(t *testing.T) {
	reserved := immutableDecision{Epoch: 1, State: immutableReserved}
	committed, err := reserved.commitWithMinimum(1, []int32{1, 2, 3}, []int32{2}, 1)
	if err != nil || committed.State != immutableCommitted || !reflect.DeepEqual(committed.PendingRepair, []int32{1, 3}) {
		t.Fatalf("commit did not record missing members: %+v, %v", committed, err)
	}
	encoded, err := json.Marshal(committed)
	var recovered immutableDecision
	if err != nil || json.Unmarshal(encoded, &recovered) != nil || !reflect.DeepEqual(recovered, committed) {
		t.Fatalf("decision did not survive encoding: %+v, %v", recovered, err)
	}
}

func TestImmutableDecisionCommit(t *testing.T) {
	reserved := immutableDecision{Epoch: 5, Size: 1, Digest: [32]byte{42}, State: immutableReserved}
	members := []int32{1, 2, 3}
	for _, test := range []struct {
		name     string
		epoch    uint64
		receipts []int32
	}{
		{"partial", 5, []int32{1, 2}},
		{"duplicate", 5, []int32{1, 2, 2}},
		{"foreign", 5, []int32{1, 2, 4}},
		{"old epoch", 4, members},
	} {
		t.Run(test.name, func(t *testing.T) {
			if result, err := reserved.commit(test.epoch, members, test.receipts); err == nil || !reflect.DeepEqual(result, reserved) {
				t.Fatalf("invalid commit changed reservation: %+v, %v", result, err)
			}
		})
	}
	committed, err := reserved.commit(5, members, []int32{3, 1, 2})
	if err != nil || committed.State != immutableCommitted || committed.Digest != reserved.Digest || committed.Size != reserved.Size {
		t.Fatalf("valid commit did not preserve the reserved identity: %+v, %v", committed, err)
	}
	if result, err := committed.commit(5, members, nil); err != nil || !reflect.DeepEqual(result, committed) {
		t.Fatalf("commit retry is not idempotent: %+v, %v", result, err)
	}
	deleted := committed
	deleted.State = immutableDeleted
	if result, err := deleted.commit(5, members, members); err == nil || !reflect.DeepEqual(result, deleted) {
		t.Fatalf("late commit changed tombstone: %+v, %v", result, err)
	}
}
