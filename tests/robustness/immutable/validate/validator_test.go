package validate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/history"
)

type fakeStore struct {
	data       map[string][]byte
	tombstones map[string]bool
	puts       int
}

func (f *fakeStore) PutChunk(_ context.Context, ref omnistore.ChunkRef, data []byte) error {
	f.puts++
	if f.tombstones[ref.ChunkID] {
		return omnistore.ErrDeleted
	}
	if old, ok := f.data[ref.ChunkID]; ok && string(old) != string(data) {
		return omnistore.ErrConflict
	}
	f.data[ref.ChunkID] = append([]byte(nil), data...)
	return nil
}
func (f *fakeStore) Stat(_ context.Context, ref omnistore.ChunkRef) (omnistore.ChunkInfo, error) {
	data, ok := f.data[ref.ChunkID]
	if !ok || f.tombstones[ref.ChunkID] {
		return omnistore.ChunkInfo{}, omnistore.ErrNotFound
	}
	return omnistore.ChunkInfo{Size: uint32(len(data))}, nil
}
func (f *fakeStore) ReadAt(_ context.Context, ref omnistore.ChunkRef, off uint32, p []byte) (int, error) {
	data, ok := f.data[ref.ChunkID]
	if !ok || f.tombstones[ref.ChunkID] {
		return 0, omnistore.ErrNotFound
	}
	if int(off) >= len(data) {
		return 0, nil
	}
	return copy(p, data[off:]), nil
}
func (f *fakeStore) ReadChunk(ctx context.Context, ref omnistore.ChunkRef, off, length uint32) ([]byte, error) {
	data := make([]byte, length)
	n, err := f.ReadAt(ctx, ref, off, data)
	return data[:n], err
}
func (f *fakeStore) Delete(_ context.Context, ref omnistore.ChunkRef) error {
	delete(f.data, ref.ChunkID)
	f.tombstones[ref.ChunkID] = true
	return nil
}
func (*fakeStore) ListChunks(context.Context, uint64, string, string, uint32) ([]omnistore.ChunkEntry, bool, string, error) {
	return nil, false, "", nil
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
	if err := Validate(context.Background(), client, []history.Operation{write("a", "success", "data")}, 1); err == nil {
		t.Fatal("lost acknowledged data passed")
	}
	if client.puts != 0 {
		t.Fatal("validator recreated lost acknowledged data")
	}
}
func TestCorruptionFails(t *testing.T) {
	client := store(map[string][]byte{"a": []byte("evil")})
	if err := Validate(context.Background(), client, []history.Operation{write("a", "success", "data")}, 1); err == nil {
		t.Fatal("corrupt data passed")
	}
}
func TestResolveUnknownUsesRecordedBytes(t *testing.T) {
	client := store(map[string][]byte{"a": []byte("data")})
	ops := []history.Operation{write("a", "success", "data"), write("b", "unknown", "pending")}
	if err := Validate(context.Background(), client, ops, 1); err != nil {
		t.Fatal(err)
	}
	if client.puts != 1 || string(client.data["b"]) != "pending" {
		t.Fatalf("wrong retry: %+v", client)
	}
}
func TestTombstoneMustPersist(t *testing.T) {
	ops := []history.Operation{write("a", "success", "data"), {Type: "delete", ObjectID: "a", Status: "success", StartedAt: 2}}
	client := store(map[string][]byte{})
	if err := Validate(context.Background(), client, ops, 1); err == nil {
		t.Fatal("lost tombstone passed")
	}
	client = store(map[string][]byte{})
	client.tombstones["a"] = true
	if err := Validate(context.Background(), client, ops, 1); err != nil {
		t.Fatal(err)
	}
}
func TestUnknownDeleteAllowsOnlyAbsenceOrOriginalContent(t *testing.T) {
	ops := []history.Operation{write("a", "success", "data"), {Type: "delete", ObjectID: "a", Status: "unknown", StartedAt: 2}}
	for _, data := range []map[string][]byte{{}, {"a": []byte("data")}} {
		client := store(data)
		if err := Validate(context.Background(), client, ops, 1); err != nil {
			t.Fatal(err)
		}
		if client.puts != 0 {
			t.Fatal("unknown Delete triggered a Put")
		}
	}
	if err := Validate(context.Background(), store(map[string][]byte{"a": []byte("evil")}), ops, 1); err == nil {
		t.Fatal("unknown Delete allowed different content")
	}
}
