package placement

import "testing"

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
			if result, err := reserved.commit(test.epoch, members, test.receipts); err == nil || result != reserved {
				t.Fatalf("invalid commit changed reservation: %+v, %v", result, err)
			}
		})
	}
	committed, err := reserved.commit(5, members, []int32{3, 1, 2})
	if err != nil || committed.State != immutableCommitted || committed.Digest != reserved.Digest || committed.Size != reserved.Size {
		t.Fatalf("valid commit did not preserve the reserved identity: %+v, %v", committed, err)
	}
	if result, err := committed.commit(5, members, nil); err != nil || result != committed {
		t.Fatalf("commit retry is not idempotent: %+v, %v", result, err)
	}
	deleted := committed
	deleted.State = immutableDeleted
	if result, err := deleted.commit(5, members, members); err == nil || result != deleted {
		t.Fatalf("late commit changed tombstone: %+v, %v", result, err)
	}
}
