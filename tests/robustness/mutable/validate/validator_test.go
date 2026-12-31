package validate

import (
	"context"
	"crypto/sha256"
	"fmt"
	"testing"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/history"
)

type readback struct {
	omnistore.ChunkAccess
	objects map[string]string
	short   bool
}

func (store readback) Stat(_ context.Context, ref omnistore.ChunkRef) (omnistore.ChunkInfo, error) {
	data, ok := store.objects[ref.ChunkID]
	if !ok {
		return omnistore.ChunkInfo{}, omnistore.ErrNotFound
	}
	return omnistore.ChunkInfo{Size: uint32(len(data))}, nil
}

func (store readback) ReadAt(_ context.Context, ref omnistore.ChunkRef, _ uint32, dst []byte) (int, error) {
	data, ok := store.objects[ref.ChunkID]
	if !ok {
		return 0, omnistore.ErrNotFound
	}
	if store.short {
		dst = dst[:len(dst)-1]
	}
	return copy(dst, data), nil
}

func write(object, data, outcome string, time int64) history.Operation {
	return history.Operation{PoolID: 1, Type: "write", ObjectID: object, Status: outcome,
		Size: len(data), SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(data))), StartedAt: time, FinishedAt: time + 1}
}

func TestBaselineCannotBeHiddenByNewWrites(t *testing.T) {
	baseline := write("baseline", "old", history.Success, 2)
	active := write("active", "new", history.Success, 4)
	client := readback{objects: map[string]string{"active": "new"}}
	if err := Validate(context.Background(), client, []history.Operation{active}, 1); err != nil {
		t.Fatal(err)
	}
	if err := Validate(context.Background(), client, []history.Operation{baseline}, 1); err == nil {
		t.Fatal("new active write concealed baseline loss")
	}
}

func TestRejectedDataCorruptionAndShortReadsFailValidation(t *testing.T) {
	ack := write("object", "good", history.Success, 2)
	rejected := write("object", "deny", history.Rejected, 4)
	for _, test := range []struct {
		name, content string
		short         bool
	}{
		{"rejected", "deny", false}, {"corrupt", "evil", false}, {"truncated", "goo", false}, {"short read", "good", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := readback{objects: map[string]string{"object": test.content}, short: test.short}
			if err := Validate(context.Background(), client, []history.Operation{ack, rejected}, 1); err == nil {
				t.Fatal("invalid storage state accepted")
			}
		})
	}
}
