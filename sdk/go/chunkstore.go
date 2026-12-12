package omnistore

import "context"

const MaxChunkSize uint32 = 4 * 1024 * 1024

// ChunkRef identifies one logical Chunk in an OmniStore pool.
type ChunkRef struct {
	PoolID  uint64
	ChunkID string
}

// ChunkInfo describes the logical content of a Chunk. It does not describe
// the physical allocation used by the storage engine.
type ChunkInfo struct {
	Size uint32
}

// ChunkEntry is one Chunk ID and its logical size returned by ListChunks.
type ChunkEntry struct {
	ChunkID string
	Size    uint32
}

// ChunkAccess exposes operations shared by Mutable and Immutable pools.
type ChunkAccess interface {
	// ReadChunk returns up to length bytes. The caller owns the returned data;
	// EOF is a short/empty result, not an error. No maximum-sized read buffer
	// is allocated when the stored payload is smaller than the requested range.
	ReadChunk(ctx context.Context, ref ChunkRef, off, length uint32) ([]byte, error)
	ReadAt(ctx context.Context, ref ChunkRef, off uint32, p []byte) (int, error)
	Stat(ctx context.Context, ref ChunkRef) (ChunkInfo, error)
	Delete(ctx context.Context, ref ChunkRef) error
	ListChunks(ctx context.Context, poolID uint64, prefix, marker string, limit uint32) ([]ChunkEntry, bool, string, error)
}

// ChunkStore is the Mutable pool contract. Callers own object/file semantics.
type ChunkStore interface {
	ChunkAccess
	WriteAt(ctx context.Context, ref ChunkRef, off uint32, p []byte) (int, error)
}

// ImmutableChunkStore is a COW backing store. Each globally unique ID has one
// writer and is never reused. Retry Put with exactly the original content.
// Put and Delete require durable acknowledgements from all three replicas.
// Failed operations can leave partial effects visible to Read, Stat and List.
// The caller controls publication and orphan collection; List is not a snapshot.
type ImmutableChunkStore interface {
	ChunkAccess
	PutChunk(ctx context.Context, ref ChunkRef, data []byte) error
}

func validateRef(ref ChunkRef) error {
	if ref.PoolID == 0 || ref.ChunkID == "" {
		return ErrInvalidArgument
	}
	return nil
}

func validateRange(ref ChunkRef, off uint32, length int) error {
	if err := validateRef(ref); err != nil {
		return err
	}
	if length < 0 {
		return ErrInvalidArgument
	}
	if off > MaxChunkSize || uint64(off)+uint64(length) > uint64(MaxChunkSize) {
		return ErrOutOfRange
	}
	return nil
}
