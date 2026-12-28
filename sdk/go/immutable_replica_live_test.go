//go:build integration

package omnistore

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"hash/crc32"
	"os"
	"strings"
	"testing"
	"time"

	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
)

func TestLiveImmutableReplicaContents(t *testing.T) {
	path := os.Getenv("OMNISTORE_NATIVE_E2E_REFERENCES")
	if path == "" {
		t.Skip("requires references from an isolated three-replica Immutable cluster")
	}
	var refs struct {
		Live, Deleted NativeChunkRef
		Size          uint32
		SHA256        [sha256.Size]byte
		CRC32C        uint32
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &refs); err != nil {
		t.Fatal(err)
	}
	if !validNativeRef(refs.Live) || !validNativeRef(refs.Deleted) || refs.Live == refs.Deleted ||
		refs.Live.PoolID != refs.Deleted.PoolID || refs.Size != MaxChunkSize {
		t.Fatalf("invalid references: %+v", refs)
	}
	mode := os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT")
	monitors := os.Getenv("OMNISTORE_E2E_MONITORS")
	if (mode != "tcp" && mode != "rdma") || monitors == "" {
		t.Fatal("requires explicit transport and Monitor endpoints")
	}
	client, err := NewNative(Config{Monitors: strings.Split(monitors, ","), DataTransport: mode, RequestTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	sdk := client.(*nativeClient)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	table := crc32.MakeTable(crc32.Castagnoli)
	for _, ref := range []NativeChunkRef{refs.Live, refs.Deleted} {
		targets, err := sdk.place(ctx, ref, "native_read")
		if err != nil || len(targets) != 3 {
			t.Fatalf("chunk %d placement = %v, %v", ref.ChunkID, targets, err)
		}
		seen := make(map[int32]bool, len(targets))
		for _, target := range targets {
			if target.OSDID <= 0 || seen[target.OSDID] || target.PoolID != ref.PoolID || target.PGID != targets[0].PGID ||
				target.ImmutableCopies != 3 || target.ImmutableWriteAcks != 3 || target.Erasure.Supported() {
				t.Fatalf("unexpected replica placement: %+v", target)
			}
			seen[target.OSDID] = true
			stat := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_STAT)
			var info datapb.NativeChunkReply
			err := sdk.call(ctx, target, stat, &info, "native_stat", "stat")
			if ref == refs.Deleted {
				if !errors.Is(mapWireError(err), ErrNotFound) {
					t.Fatalf("OSD %d: deleted chunk %d: %v", target.OSDID, ref.ChunkID, err)
				}
				t.Logf("OSD %d verified tombstone visibility for pool=%d pg=%d chunk=%d", target.OSDID, ref.PoolID, target.PGID, ref.ChunkID)
				continue
			}
			if err != nil || info.GetSize_() != refs.Size {
				t.Fatalf("OSD %d: chunk %d stat size=%d: %v", target.OSDID, ref.ChunkID, info.GetSize_(), err)
			}
			read := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_READ)
			read.Length = uint64(refs.Size)
			var content datapb.NativeChunkReply
			if err := sdk.call(ctx, target, read, &content, "native_read", "read"); err != nil {
				t.Fatalf("OSD %d: chunk %d read: %v", target.OSDID, ref.ChunkID, err)
			}
			if len(content.GetData()) != int(refs.Size) || sha256.Sum256(content.GetData()) != refs.SHA256 ||
				crc32.Checksum(content.GetData(), table) != refs.CRC32C {
				t.Fatalf("OSD %d: chunk %d returned incorrect payload (size=%d)", target.OSDID, ref.ChunkID, len(content.GetData()))
			}
			t.Logf("OSD %d verified pool=%d pg=%d chunk=%d len=%d crc32c=%08x (%s)",
				target.OSDID, ref.PoolID, target.PGID, ref.ChunkID, refs.Size, refs.CRC32C, mode)
		}
	}
}
