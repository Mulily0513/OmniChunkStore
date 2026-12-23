package immutable

import (
	"bytes"
	"crypto/sha256"
	"testing"
)

func TestChecksumEncoding(t *testing.T) {
	if got := checksums([]byte("123456789")); !bytes.Equal(got, []byte{0x83, 0x92, 0x06, 0xe3}) {
		t.Fatalf("Castagnoli wire vector: %x", got)
	}
	for _, size := range []int{0, 1, 4096, 32767, 32768, 32769, 1 << 20, maxChunkSize - 1, maxChunkSize} {
		payload := bytes.Repeat([]byte{0}, size)
		got := checksums(payload)
		if want := 4 * ((size + 32767) / 32768); len(got) != want {
			t.Fatalf("size %d: checksum bytes %d, want %d", size, len(got), want)
		}
	}
	payload := append(make([]byte, checksumBlock), []byte("123456789")...)
	if got := checksums(payload); !bytes.Equal(got, []byte{0xad, 0xba, 0x43, 0xbc, 0x83, 0x92, 0x06, 0xe3}) {
		t.Fatalf("two-block wire vector: %x", got)
	}
}

func BenchmarkChunkChecksums(b *testing.B) {
	payload := make([]byte, maxChunkSize)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for iteration := 0; iteration < b.N; iteration++ {
		_ = checksums(payload)
	}
}

func BenchmarkChunkSHA256(b *testing.B) {
	payload := make([]byte, maxChunkSize)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for iteration := 0; iteration < b.N; iteration++ {
		_ = sha256.Sum256(payload)
	}
}
