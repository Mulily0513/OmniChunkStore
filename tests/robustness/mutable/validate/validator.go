package validate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/history"
	"omnistorage/tests/robustness/mutable/model"
)

// Validate checks recovered data against the durable operation model. Every
// acknowledged write must remain readable. A timed-out write has an unknown
// outcome, so its payload is accepted only when it was actually present in
// the recorded request history; arbitrary or corrupted data still fails.
func Validate(ctx context.Context, client omnistore.ChunkAccess, operations []history.Operation, poolID uint64) error {
	for _, op := range operations {
		if op.PoolID != poolID {
			return fmt.Errorf("operation %s belongs to pool %d, expected %d", op.ID, op.PoolID, poolID)
		}
	}
	expected, err := model.BuildExpected(operations)
	if err != nil {
		return err
	}
	for _, object := range model.SortedExpected(expected) {
		ref := omnistore.ChunkRef{PoolID: poolID, ChunkID: object.ObjectID}
		info, err := client.Stat(ctx, ref)
		if object.MayBeAbsent && errors.Is(err, omnistore.ErrNotFound) {
			n, err := client.ReadAt(ctx, ref, 0, make([]byte, 1))
			if n != 0 || !errors.Is(err, omnistore.ErrNotFound) {
				return fmt.Errorf("stat and read disagree on absence of %s: n=%d err=%v", object.ObjectID, n, err)
			}
			continue
		}
		if err != nil {
			return fmt.Errorf("stat %s: %w", object.ObjectID, err)
		}
		if len(object.Candidates) == 0 {
			return fmt.Errorf("no valid write candidates for %s", object.ObjectID)
		}
		sizeAllowed := false
		for _, candidateSize := range object.Candidates {
			if candidateSize == info.Size {
				sizeAllowed = true
				break
			}
		}
		if !sizeAllowed {
			return fmt.Errorf("size mismatch for %s: got %d; candidates=%v", object.ObjectID, info.Size, object.Candidates)
		}
		data := make([]byte, info.Size)
		read, err := client.ReadAt(ctx, ref, 0, data)
		if err != nil {
			return fmt.Errorf("read %s: %w", object.ObjectID, err)
		}
		if read != len(data) {
			return fmt.Errorf("short read for %s: got %d want one of %v", object.ObjectID, read, candidateSizes(object.Candidates))
		}
		sum := sha256.Sum256(data)
		got := hex.EncodeToString(sum[:])
		candidateSize, ok := object.Candidates[got]
		if !ok || candidateSize != info.Size {
			return fmt.Errorf("checksum mismatch for %s: got %s size=%d; candidates=%v", object.ObjectID, got, info.Size, object.Candidates)
		}
	}
	return nil
}

func candidateSizes(candidates map[string]uint32) []uint32 {
	seen := make(map[uint32]struct{}, len(candidates))
	result := make([]uint32, 0, len(candidates))
	for _, size := range candidates {
		if _, ok := seen[size]; ok {
			continue
		}
		seen[size] = struct{}{}
		result = append(result, size)
	}
	return result
}
