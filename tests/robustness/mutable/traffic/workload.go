package traffic

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/history"
)

// Step serializes overwrites of one worker-owned object. This retains the
// original smoke model, not a multi-writer linearizability checker.
func Step(ctx context.Context, client omnistore.ChunkStore, recorder *history.Recorder, poolID uint64, worker int, version uint64) error {
	objectID := fmt.Sprintf("robustness/object-%03d", worker)
	payload := []byte(fmt.Sprintf("object=%s version=%020d", objectID, version))
	ref := omnistore.ChunkRef{PoolID: poolID, ChunkID: objectID}
	started := time.Now().UnixNano()
	n, err := client.WriteAt(ctx, ref, 0, payload)
	op := history.Operation{
		ID: fmt.Sprintf("w-%d-%d", worker, version), Worker: worker, PoolID: poolID, Type: "write", ObjectID: objectID,
		Size: len(payload), SHA256: digest(payload), StartedAt: started, FinishedAt: time.Now().UnixNano(),
		Status: "success",
	}
	if err != nil || n != len(payload) {
		op.Status = "error"
		op.ErrorClass = history.ClassifyClientError(err)
		op.Error = fmt.Sprintf("write: n=%d, err=%v", n, err)
		return recorder.Append(op)
	}
	if err := recorder.Append(op); err != nil {
		return err
	}
	started = time.Now().UnixNano()
	buf := make([]byte, len(payload))
	n, err = client.ReadAt(ctx, ref, 0, buf)
	read := history.Operation{
		ID: fmt.Sprintf("r-%d-%d", worker, version), Worker: worker, PoolID: poolID, Type: "read", ObjectID: objectID,
		ExpectedSHA256: digest(payload),
		Size:           n, StartedAt: started, FinishedAt: time.Now().UnixNano(), Status: "success",
	}
	if n >= 0 && n <= len(buf) {
		read.SHA256 = digest(buf[:n])
	}
	if err != nil || n != len(buf) {
		read.Status = "error"
		read.ErrorClass = history.ClassifyClientError(err)
		read.Error = fmt.Sprintf("read: n=%d, err=%v", n, err)
		return recorder.Append(read)
	}
	if string(buf) != string(payload) {
		read.Status = "mismatch"
		read.ErrorClass = "data-mismatch"
		if err := recorder.Append(read); err != nil {
			return err
		}
		return fmt.Errorf("read-after-write mismatch for %s", objectID)
	}
	return recorder.Append(read)
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
