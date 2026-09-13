package omnistore

import (
	"errors"
	"testing"
)

func TestChunkRangeBoundaries(t *testing.T) {
	ref := ChunkRef{PoolID: 1, ChunkID: "chunk-1"}
	tests := []struct {
		name   string
		off    uint32
		length int
		want   error
	}{
		{name: "empty at end", off: MaxChunkSize, length: 0},
		{name: "one byte at end", off: MaxChunkSize - 1, length: 1},
		{name: "crosses end", off: MaxChunkSize - 1, length: 2, want: ErrOutOfRange},
		{name: "offset past end", off: MaxChunkSize + 1, length: 0, want: ErrOutOfRange},
		{name: "negative length", off: 0, length: -1, want: ErrInvalidArgument},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := validateRange(ref, tt.off, tt.length); !errors.Is(got, tt.want) {
				t.Fatalf("validateRange() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestChunkReferenceValidation(t *testing.T) {
	for _, ref := range []ChunkRef{{}, {PoolID: 1}, {ChunkID: "chunk"}} {
		if !errors.Is(validateRef(ref), ErrInvalidArgument) {
			t.Fatalf("validateRef(%+v) did not reject invalid reference", ref)
		}
	}
}
