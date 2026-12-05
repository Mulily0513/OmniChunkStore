package traffic

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/history"
)

// Step creates a new identity, retries the exact bytes and tests conflicts.
// Every fourth identity is deleted and tested for permanent non-reuse.
// The narrow interface deliberately excludes WriteAt.
func Step(ctx context.Context, client omnistore.ImmutableChunkStore, recorder *history.Recorder, poolID uint64, worker int, sequence uint64) error {
	id := fmt.Sprintf("robustness/immutable-%03d-%020d", worker, sequence)
	ref := omnistore.ChunkRef{PoolID: poolID, ChunkID: id}
	payload := []byte("immutable object=" + id)
	record := func(kind string, data []byte, expected error, call func() error) (bool, error) {
		started := time.Now().UnixNano()
		callErr := call()
		op := history.Operation{
			ID: fmt.Sprintf("%s-%d-%d-%d", kind, worker, sequence, started), Worker: worker,
			Type: kind, ObjectID: id, Size: len(data), SHA256: digest(data),
			StartedAt: started, FinishedAt: time.Now().UnixNano(), Status: "success",
		}
		if kind == "put" {
			op.Data = data
		}
		switch {
		case expected != nil && errors.Is(callErr, expected):
			switch kind {
			case "put-conflict":
				op.Status = "conflict"
			case "put-deleted":
				op.Status = "deleted"
			case "stat-deleted":
				op.Status = "not-found"
			}
		case transient(callErr):
			op.Status, op.Error = "unknown", callErr.Error()
		case callErr != nil || expected != nil:
			op.Status = "mismatch"
			op.Error = fmt.Sprintf("got %v, want %v", callErr, expected)
		}
		if err := recorder.Append(op); err != nil {
			return false, err
		}
		if op.Status == "mismatch" {
			return false, fmt.Errorf("%s %s: %s", kind, id, op.Error)
		}
		return op.Status != "unknown", nil
	}
	put := func() error { return client.PutChunk(ctx, ref, payload) }
	ok, err := record("put", payload, nil, put)
	if err != nil || !ok {
		return err
	}
	ok, err = record("put", payload, nil, put)
	if err != nil || !ok {
		return err
	}
	_, err = record("put-conflict", []byte("different content"), omnistore.ErrConflict,
		func() error { return client.PutChunk(ctx, ref, []byte("different content")) })
	if err != nil {
		return err
	}

	started := time.Now().UnixNano()
	buf := make([]byte, len(payload))
	n, readErr := client.ReadAt(ctx, ref, 0, buf)
	op := history.Operation{
		ID: fmt.Sprintf("read-%d-%d", worker, sequence), Worker: worker, Type: "read", ObjectID: id,
		Size: n, StartedAt: started, FinishedAt: time.Now().UnixNano(), Status: "success",
	}
	if n >= 0 && n <= len(buf) {
		op.SHA256 = digest(buf[:n])
	}
	if transient(readErr) {
		op.Status, op.Error = "unknown", readErr.Error()
	} else if readErr != nil || n != len(payload) || !bytes.Equal(buf, payload) {
		op.Status = "mismatch"
		op.Error = fmt.Sprintf("read: n=%d err=%v data matches=%v", n, readErr, bytes.Equal(buf, payload))
	}
	if err := recorder.Append(op); err != nil {
		return err
	}
	if op.Status == "mismatch" {
		return fmt.Errorf("read %s: %s", id, op.Error)
	}
	if sequence%4 != 0 {
		return nil
	}

	ok, err = record("delete", nil, nil, func() error { return client.Delete(ctx, ref) })
	if err != nil || !ok {
		return err
	}
	_, err = record("put-deleted", payload, omnistore.ErrDeleted, put)
	if err != nil {
		return err
	}
	_, err = record("stat-deleted", nil, omnistore.ErrNotFound,
		func() error { _, err := client.Stat(ctx, ref); return err })
	return err
}

func transient(err error) bool {
	return errors.Is(err, omnistore.ErrUnavailable) || errors.Is(err, omnistore.ErrNotLeader) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
