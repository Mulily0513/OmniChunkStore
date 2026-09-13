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

// ChunkStore is the language-neutral storage contract exposed by OmniStore.
// Object and file semantics are implemented by callers such as JuiceFS or
// Silo.
type ChunkStore interface {
	ReadAt(ctx context.Context, ref ChunkRef, off uint32, p []byte) (int, error)
	WriteAt(ctx context.Context, ref ChunkRef, off uint32, p []byte) (int, error)
	Stat(ctx context.Context, ref ChunkRef) (ChunkInfo, error)
	Delete(ctx context.Context, ref ChunkRef) error
	ListChunks(ctx context.Context, poolID uint64, prefix, marker string, limit uint32) ([]ChunkEntry, bool, string, error)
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
