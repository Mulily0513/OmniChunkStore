//go:build integration

package sdk_e2e

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	omnistore "omnistorage/sdk/go"
)

func TestNativeWriteOnceCluster(t *testing.T) {
	file := os.Getenv("OMNISTORE_NATIVE_E2E_REFERENCES")
	if file == "" {
		t.Skip("requires an isolated native immutable cluster")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cfg := omnistore.Config{Monitors: immutableMonitors(), DataTransport: os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"),
		RequestTimeout: 5 * time.Second, MaxRetries: 10}
	legacy, err := omnistore.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	waitImmutableReady(t, ctx, legacy)
	client, err := omnistore.NewNative(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	payload := immutableLargeData()
	var refs struct{ Live, Deleted omnistore.NativeChunkRef }
	restart := os.Getenv("OMNISTORE_NATIVE_E2E_RESTART") == "1"
	if restart {
		encoded, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(encoded, &refs); err != nil {
			t.Fatal(err)
		}
	} else {
		refs.Live, err = client.PutChunk(ctx, 2, payload)
		if err != nil || refs.Live.ChunkID == 0 {
			t.Fatalf("native Put: %+v %v", refs.Live, err)
		}
		refs.Deleted, err = client.PutChunk(ctx, 2, nil)
		if err != nil || refs.Deleted.ChunkID == 0 || refs.Deleted == refs.Live {
			t.Fatalf("native empty Put: %+v %v", refs.Deleted, err)
		}
		if err := client.DeleteChunk(ctx, refs.Deleted); err != nil {
			t.Fatal(err)
		}
		if err := client.DeleteChunk(ctx, refs.Deleted); err != nil {
			t.Fatalf("idempotent Delete: %v", err)
		}
		encoded, err := json.Marshal(refs)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, encoded, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if info, err := client.StatChunk(ctx, refs.Live); err != nil || int(info.Size) != len(payload) {
		t.Fatalf("native Stat: %+v %v", info, err)
	}
	if _, err := client.StatChunk(ctx, refs.Deleted); !errors.Is(err, omnistore.ErrNotFound) {
		t.Fatalf("deleted native chunk visible: %v", err)
	}
	for _, limits := range [][2]int{{0, len(payload)}, {4096, 4096}, {32765, 17}} {
		start, length := limits[0], limits[1]
		buffer := make([]byte, length)
		if n, err := client.ReadAt(ctx, refs.Live, uint32(start), buffer); err != nil || n != length ||
			!bytes.Equal(buffer, payload[start:start+length]) {
			t.Fatalf("native range offset=%d length=%d n=%d: %v", start, length, n, err)
		}
	}
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], uint64(refs.Live.ChunkID))
	legacyRef := omnistore.ChunkRef{PoolID: 2, ChunkID: string(key[:])}
	if !restart {
		if _, err := legacy.Stat(ctx, legacyRef); !errors.Is(err, omnistore.ErrNotFound) {
			t.Fatalf("legacy API sees native storage: %v", err)
		}
		if err := legacy.PutChunk(ctx, legacyRef, []byte("legacy")); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := legacy.ReadAt(ctx, legacyRef, 0, make([]byte, 6)); n != 6 || (err != nil && err != io.EOF) {
		t.Fatalf("legacy binary key not independently accessible: %d %v", n, err)
	}
	if restart {
		if err := client.DeleteChunk(ctx, refs.Live); err != nil {
			t.Fatal(err)
		}
		if _, err := legacy.Stat(ctx, legacyRef); err != nil {
			t.Fatalf("native Delete affected legacy chunk: %v", err)
		}
		if err := legacy.Delete(ctx, legacyRef); err != nil {
			t.Fatal(err)
		}
	}
}
