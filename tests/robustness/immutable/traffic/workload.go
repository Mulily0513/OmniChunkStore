package traffic

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"time"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/history"
)

func Step(ctx context.Context, client omnistore.NativeClient, recorder *history.Recorder, poolID uint64, worker int, sequence uint64) error {
	payload := []byte(fmt.Sprintf("immutable worker=%d sequence=%d", worker, sequence))
	var id string
	var ref omnistore.NativeChunkRef
	record := func(kind string, data []byte, expected error, call func() error) (bool, error) {
		started := time.Now().UnixNano()
		callErr := call()
		op := history.Operation{
			ID: fmt.Sprintf("%s-%d-%d-%d", kind, worker, sequence, started), Worker: worker, PoolID: poolID,
			Type: kind, ObjectID: id, Size: len(data), SHA256: digest(data),
			StartedAt: started, FinishedAt: time.Now().UnixNano(), Status: "success",
		}
		if kind == "put" {
			op.Data = data
		}
		switch {
		case expected != nil && errors.Is(callErr, expected):
			history.RecordError(&op, callErr, false)
			op.ErrorClass = "not-found"
			op.ExpectedError = true
		case transient(callErr):
			history.RecordError(&op, callErr, kind == "put" || kind == "delete")
		case callErr != nil || expected != nil:
			op.Status = "mismatch"
			op.ErrorClass = "data-mismatch"
			op.Error = fmt.Sprintf("got %v, want %v", callErr, expected)
		}
		if err := recorder.Append(op); err != nil {
			return false, err
		}
		if op.Status == "mismatch" {
			return false, fmt.Errorf("%s %s: %s", kind, id, op.Error)
		}
		return op.Status == history.Success, nil
	}
	ok, err := record("put", payload, nil, func() error {
		var err error
		ref, err = client.PutChunk(ctx, poolID, payload)
		if ref.ChunkID != 0 {
			id = strconv.FormatUint(uint64(ref.ChunkID), 10)
		} else if err == nil {
			return fmt.Errorf("successful Put returned no ChunkID")
		}
		return err
	})
	if err != nil || !ok {
		return err
	}

	started := time.Now().UnixNano()
	buf := make([]byte, len(payload))
	n, readErr := client.ReadAt(ctx, ref, 0, buf)
	op := history.Operation{
		ID: fmt.Sprintf("read-%d-%d", worker, sequence), Worker: worker, PoolID: poolID, Type: "read", ObjectID: id,
		ExpectedSHA256: digest(payload),
		Size:           n, StartedAt: started, FinishedAt: time.Now().UnixNano(), Status: "success",
	}
	if n >= 0 && n <= len(buf) {
		op.SHA256 = digest(buf[:n])
	}
	if transient(readErr) {
		history.RecordCount(&op, n, len(buf), readErr, false)
	} else if readErr != nil || n != len(payload) || !bytes.Equal(buf, payload) {
		op.Status = "mismatch"
		op.ErrorClass = "data-mismatch"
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

	ok, err = record("delete", nil, nil, func() error { return client.DeleteChunk(ctx, ref) })
	if err != nil || !ok {
		return err
	}
	_, err = record("stat-deleted", nil, omnistore.ErrNotFound,
		func() error { _, err := client.StatChunk(ctx, ref); return err })
	return err
}

func recordImmutableOp(recorder *history.Recorder, poolID uint64, worker int, sequence uint64, kind, id string, data []byte, expected error, call func() error) (bool, error) {
	started := time.Now().UnixNano()
	callErr := call()
	op := history.Operation{
		ID: fmt.Sprintf("%s-%d-%d-%d", kind, worker, sequence, started), Worker: worker, PoolID: poolID,
		Type: kind, ObjectID: id, Size: len(data), SHA256: digest(data),
		StartedAt: started, FinishedAt: time.Now().UnixNano(), Status: history.Success,
	}
	switch {
	case expected != nil && errors.Is(callErr, expected):
		history.RecordError(&op, callErr, false)
		op.ErrorClass = "not-found"
		op.ExpectedError = true
	case transient(callErr):
		history.RecordError(&op, callErr, kind == "put" || kind == "delete")
	case callErr != nil || expected != nil:
		op.Status = history.Mismatch
		op.ErrorClass = "data-mismatch"
		op.Error = fmt.Sprintf("got %v, want %v", callErr, expected)
	}
	if err := recorder.Append(op); err != nil {
		return false, err
	}
	if op.Status == history.Mismatch {
		return false, fmt.Errorf("%s %s: %s", kind, id, op.Error)
	}
	return op.Status == history.Success, nil
}

// DeleteStep runs against a pre-seeded dedicated delete target without depending on Put succeeding.
func DeleteStep(ctx context.Context, client omnistore.NativeClient, recorder *history.Recorder, poolID uint64, worker int, sequence uint64, ref omnistore.NativeChunkRef, id string) (bool, error) {
	return recordImmutableOp(recorder, poolID, worker, sequence, "delete", id, nil, nil, func() error {
		return client.DeleteChunk(ctx, ref)
	})
}

func StatDeletedStep(ctx context.Context, client omnistore.NativeClient, recorder *history.Recorder, poolID uint64, worker int, sequence uint64, ref omnistore.NativeChunkRef, id string) error {
	_, err := recordImmutableOp(recorder, poolID, worker, sequence, "stat-deleted", id, nil, omnistore.ErrNotFound, func() error {
		_, err := client.StatChunk(ctx, ref)
		return err
	})
	return err
}

func transient(err error) bool {
	return errors.Is(err, omnistore.ErrUnavailable) || errors.Is(err, omnistore.ErrNotLeader) ||
		errors.Is(err, omnistore.ErrUnknownOutcome) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
