package validate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"testing"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/history"
)

type fakeStore struct {
	data       map[string][]byte
	tombstones map[string]bool
}

func (f *fakeStore) StatChunk(_ context.Context, ref omnistore.NativeChunkRef) (omnistore.ChunkInfo, error) {
	data, ok := f.data[strconv.FormatUint(uint64(ref.ChunkID), 10)]
	if !ok || f.tombstones[strconv.FormatUint(uint64(ref.ChunkID), 10)] {
		return omnistore.ChunkInfo{}, omnistore.ErrNotFound
	}
	return omnistore.ChunkInfo{Size: uint32(len(data))}, nil
}
func (f *fakeStore) ReadAt(_ context.Context, ref omnistore.NativeChunkRef, off uint32, p []byte) (int, error) {
	data, ok := f.data[strconv.FormatUint(uint64(ref.ChunkID), 10)]
	if !ok || f.tombstones[strconv.FormatUint(uint64(ref.ChunkID), 10)] {
		return 0, omnistore.ErrNotFound
	}
	if int(off) >= len(data) {
		return 0, nil
	}
	return copy(p, data[off:]), nil
}
func write(id, status, data string) history.Operation {
	sum := sha256.Sum256([]byte(data))
	return history.Operation{ID: id, Type: "put", ObjectID: id, Size: len(data), Data: []byte(data),
		SHA256: hex.EncodeToString(sum[:]), Status: status, StartedAt: 1}
}
func store(data map[string][]byte) *fakeStore {
	return &fakeStore{data: data, tombstones: map[string]bool{}}
}

func TestMissingAcknowledgedChunkFailsWithoutRecreation(t *testing.T) {
	client := store(map[string][]byte{})
	if err := Validate(context.Background(), client, []history.Operation{write("1", "success", "data")}, 1); err == nil {
		t.Fatal("lost acknowledged data passed")
	}

}
func TestCorruptionFails(t *testing.T) {
	client := store(map[string][]byte{"1": []byte("evil")})
	if err := Validate(context.Background(), client, []history.Operation{write("1", "success", "data")}, 1); err == nil {
		t.Fatal("corrupt data passed")
	}
}
func TestUnknownPutDoesNotPublishAReference(t *testing.T) {
	client := store(map[string][]byte{"1": []byte("data")})
	ops := []history.Operation{write("1", "success", "data"), write("", "unknown", "pending")}
	if err := Validate(context.Background(), client, ops, 1); err != nil {
		t.Fatal(err)
	}

}
func TestAcknowledgedDeletionMustRemainAbsent(t *testing.T) {
	ops := []history.Operation{write("1", "success", "data"), {Type: "delete", ObjectID: "1", Status: "success", StartedAt: 2}}
	client := store(map[string][]byte{"1": []byte("data")})
	if err := Validate(context.Background(), client, ops, 1); err == nil {
		t.Fatal("visible deleted data passed")
	}
	client = store(map[string][]byte{})
	client.tombstones["1"] = true
	if err := Validate(context.Background(), client, ops, 1); err != nil {
		t.Fatal(err)
	}
}
func TestUnknownDeleteAllowsOnlyAbsenceOrOriginalContent(t *testing.T) {
	ops := []history.Operation{write("1", "success", "data"), {Type: "delete", ObjectID: "1", Status: "unknown", StartedAt: 2}}
	for _, data := range []map[string][]byte{{}, {"1": []byte("data")}} {
		client := store(data)
		if err := Validate(context.Background(), client, ops, 1); err != nil {
			t.Fatal(err)
		}

	}
	if err := Validate(context.Background(), store(map[string][]byte{"1": []byte("evil")}), ops, 1); err == nil {
		t.Fatal("unknown Delete allowed different content")
	}
}
