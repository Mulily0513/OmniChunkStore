package validate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/history"
	"omnistorage/tests/robustness/immutable/model"
)

func Validate(ctx context.Context, client omnistore.ImmutableChunkStore, operations []history.Operation, poolID uint64) error {
	objects, err := model.BuildExpected(operations)
	if err != nil {
		return err
	}
	for _, object := range model.SortedExpected(objects) {
		ref := omnistore.ChunkRef{PoolID: poolID, ChunkID: object.ObjectID}
		info, err := client.Stat(ctx, ref)
		if object.Deleted {
			if !errors.Is(err, omnistore.ErrNotFound) {
				return fmt.Errorf("deleted Chunk %s must be absent: %v", object.ObjectID, err)
			}
			if _, err := client.ReadAt(ctx, ref, 0, make([]byte, 1)); !errors.Is(err, omnistore.ErrNotFound) {
				return fmt.Errorf("deleted Chunk %s remains readable: %v", object.ObjectID, err)
			}
			// A different payload must also be rejected: tombstones protect
			// the identity, not merely its previous content hash.
			if err := client.PutChunk(ctx, ref, []byte("resurrection probe")); !errors.Is(err, omnistore.ErrDeleted) {
				return fmt.Errorf("tombstone lost for %s: %v", object.ObjectID, err)
			}
			continue
		}
		if object.MayBeDeleted {
			// A timed-out Delete may have completed. Do not retry Put and
			// accidentally create new data when deletion has an unknown result.
			if errors.Is(err, omnistore.ErrNotFound) {
				continue
			}
		} else if !object.Required {
			// Resolve only unacknowledged creates using the exact recorded
			// bytes. Never repair/recreate a missing acknowledged Chunk.
			if err != nil && !errors.Is(err, omnistore.ErrNotFound) && !errors.Is(err, omnistore.ErrUnavailable) {
				return fmt.Errorf("probe unknown Put %s: %w", object.ObjectID, err)
			}
			if err == nil {
				if err := checkContent(ctx, client, ref, object, info); err != nil {
					return err
				}
			}
			if err := client.PutChunk(ctx, ref, object.Data); err != nil {
				return fmt.Errorf("resolve unknown Put %s: %w", object.ObjectID, err)
			}
			info, err = client.Stat(ctx, ref)
		}
		if err != nil {
			return fmt.Errorf("required Chunk %s missing/unavailable: %w", object.ObjectID, err)
		}
		if err := checkContent(ctx, client, ref, object, info); err != nil {
			return err
		}
	}
	return nil
}

func checkContent(ctx context.Context, client omnistore.ChunkAccess, ref omnistore.ChunkRef, object model.ExpectedObject, info omnistore.ChunkInfo) error {
	if info.Size != object.Size {
		return fmt.Errorf("size mismatch for %s: got %d want %d", object.ObjectID, info.Size, object.Size)
	}
	data := make([]byte, info.Size)
	n, err := client.ReadAt(ctx, ref, 0, data)
	if err != nil {
		return fmt.Errorf("read %s: %w", object.ObjectID, err)
	}
	if n != len(data) {
		return fmt.Errorf("short read for %s: got %d want %d", object.ObjectID, n, len(data))
	}
	sum := sha256.Sum256(data)
	if got := hex.EncodeToString(sum[:]); got != object.SHA256 {
		return fmt.Errorf("checksum mismatch for %s: got %s want %s", object.ObjectID, got, object.SHA256)
	}
	return nil
}
