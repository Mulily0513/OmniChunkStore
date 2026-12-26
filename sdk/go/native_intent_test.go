package omnistore

import (
	"errors"
	"testing"

	"omnistorage/sdk/go/internal/immutable"
	"omnistorage/sdk/go/internal/routing"
)

func TestNativeWriteAttemptPlacement(t *testing.T) {
	targets := []routing.Target{
		{PoolID: 2, PGID: 8, OSDID: 1, Immutable: true},
		{PoolID: 2, PGID: 8, OSDID: 3, Immutable: true},
		{PoolID: 2, PGID: 8, OSDID: 2, Immutable: true},
	}
	attempt := writeAttempt(101, targets)
	if attempt.Ref != (NativeChunkRef{PoolID: 2, ChunkID: 101}) || attempt.PGID != 8 ||
		attempt.Epoch != immutable.Epoch || attempt.OSDIDs != [3]int32{1, 3, 2} {
		t.Fatalf("unexpected attempt: %+v", attempt)
	}
	if err := attempt.checkPlacement([]routing.Target{targets[2], targets[1], targets[0]}); err != nil {
		t.Fatalf("order of replicas must not affect recovery: %v", err)
	}
	for _, change := range []func(*NativeWriteAttempt){
		func(attempt *NativeWriteAttempt) { attempt.Ref.PoolID++ },
		func(attempt *NativeWriteAttempt) { attempt.PGID++ },
		func(attempt *NativeWriteAttempt) { attempt.Epoch++ },
		func(attempt *NativeWriteAttempt) { attempt.OSDIDs[2]++ },
	} {
		mismatch := attempt
		change(&mismatch)
		if err := mismatch.checkPlacement(targets); !errors.Is(err, ErrConflict) {
			t.Errorf("expected rejected placement %+v; got %v", mismatch, err)
		}
	}
	if err := attempt.checkPlacement(targets[:2]); err == nil {
		t.Error("incomplete placement must not be used for recovery")
	}
}

func TestNativeWriteAttemptRetainsSmallerReplicaSet(t *testing.T) {
	for size := 1; size <= 2; size++ {
		targets := make([]routing.Target, size)
		for index := range targets {
			targets[index] = routing.Target{PoolID: 2, PGID: 8, OSDID: int32(index + 11), Immutable: true, ImmutableCopies: uint32(size)}
		}
		attempt := writeAttempt(101, targets)
		if err := attempt.checkPlacement(targets); err != nil {
			t.Fatalf("original %d-replica placement rejected: %v", size, err)
		}
		attempt.OSDIDs[size] = 13
		if err := attempt.checkPlacement(targets); !errors.Is(err, ErrConflict) {
			t.Fatalf("accepted stale larger replica set: %v", err)
		}
	}
}
