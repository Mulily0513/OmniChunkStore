//go:build integration

package sdk_e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	omnistore "omnistorage/sdk/go"
)

func TestNativeWriteOnceCluster(t *testing.T) {
	file := os.Getenv("OMNISTORE_NATIVE_E2E_REFERENCES")
	if file == "" {
		t.Skip("requires an isolated native immutable cluster")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	cfg := omnistore.Config{Monitors: immutableMonitors(), DataTransport: os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"),
		RequestTimeout: 5 * time.Second, MaxRetries: 40}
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
		checkConcurrentImmutableWrites(t, ctx, cfg)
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
	checkImmutableRead(t, ctx, client, refs.Live, payload)
	checkImmutableReadLeases(t, ctx, cfg, refs.Live, payload)
	if restart {
		if err := client.DeleteChunk(ctx, refs.Live); err != nil {
			t.Fatal(err)
		}
		if _, err := client.StatChunk(ctx, refs.Live); !errors.Is(err, omnistore.ErrNotFound) {
			t.Fatalf("deleted native data remains visible after restart: %v", err)
		}
	}
}

func checkImmutableRead(t *testing.T, ctx context.Context, client omnistore.NativeClient, ref omnistore.NativeChunkRef, payload []byte) {
	t.Helper()
	for _, limits := range [][2]int{{0, len(payload)}, {4096, 4096}, {32765, 17}, {1024*1024 - 513, 1024*1024 + 19}} {
		start, length := limits[0], limits[1]
		end := start + length
		if end > len(payload) {
			end = len(payload)
		}
		buffer := make([]byte, length)
		if count, err := client.ReadAt(ctx, ref, uint32(start), buffer); err != nil || count != end-start ||
			!bytes.Equal(buffer[:count], payload[start:end]) {
			t.Fatalf("range offset=%d length=%d n=%d: %v", start, length, count, err)
		}
	}
}

func checkImmutableReadLeases(t *testing.T, ctx context.Context, cfg omnistore.Config, ref omnistore.NativeChunkRef, payload []byte) {
	t.Helper()
	registry := prometheus.NewRegistry()
	cfg.MetricsRegisterer = registry
	client, err := omnistore.NewNative(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	reader, ok := client.(omnistore.NativeLeaseClient)
	if !ok {
		t.Fatal("native client lacks read lease API")
	}
	var leases []omnistore.ChunkReadLease
	const leaseSize = 1024*1024 + 19
	for index := 0; index < 8; index++ {
		lease, err := reader.ReadLease(ctx, ref, uint32(index), leaseSize)
		if err != nil || lease == nil {
			t.Fatalf("read lease %d: %v", index, err)
		}
		defer lease.Close()
		leases = append(leases, lease)
	}
	if extra, err := reader.ReadLease(ctx, ref, 0, leaseSize); !errors.Is(err, omnistore.ErrUnavailable) || extra != nil {
		if extra != nil {
			extra.Close()
		}
		t.Fatalf("read lease limit: %v", err)
	}
	dst := make([]byte, leaseSize)
	if count, err := client.ReadAt(ctx, ref, 0, dst); err != nil || count != leaseSize || !bytes.Equal(dst, payload[:leaseSize]) {
		t.Fatalf("ReadAt while leases are held: %d, %v", count, err)
	}
	leases[0].Close()
	lease, err := reader.ReadLease(ctx, ref, 0, leaseSize)
	if err != nil {
		t.Fatalf("read lease after release: %v", err)
	}
	defer lease.Close()
	leases[0] = lease
	if os.Getenv("OMNISTORE_E2E_REQUIRE_SPLIT") == "1" {
		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		var leasedBytes float64
		for _, family := range families {
			if family.GetName() != "omnistore_sdk_payload_path_bytes_total" {
				continue
			}
			for _, metric := range family.GetMetric() {
				for _, label := range metric.GetLabel() {
					if label.GetName() == "stage" && label.GetValue() == "native_read_lease" {
						leasedBytes = metric.GetCounter().GetValue()
					}
				}
			}
		}
		if leasedBytes != 9*leaseSize {
			t.Fatalf("native read leased bytes: got %.0f, want %d", leasedBytes, 9*leaseSize)
		}
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	for index, lease := range leases {
		if err := lease.WithBytes(func(data []byte) error {
			if !bytes.Equal(data, payload[index:index+leaseSize]) {
				t.Fatalf("read lease %d: stale or corrupt bytes after closing client", index)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		lease.Close()
		if err := lease.WithBytes(func([]byte) error { return nil }); !errors.Is(err, omnistore.ErrInvalidArgument) {
			t.Fatalf("closed read lease still usable: %v", err)
		}
	}
}

func checkConcurrentImmutableWrites(t *testing.T, ctx context.Context, cfg omnistore.Config) {
	t.Helper()
	var group sync.WaitGroup
	var refs [8]omnistore.NativeChunkRef
	for writer := 0; writer < 2; writer++ {
		client, err := omnistore.NewNative(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { client.Close() })
		for offset := 0; offset < 4; offset++ {
			index := writer*4 + offset
			group.Add(1)
			go func() {
				defer group.Done()
				payload := []byte{byte(index)}
				ref, err := client.PutChunk(ctx, 2, payload)
				if err != nil || ref.ChunkID == 0 {
					t.Errorf("concurrent put: %+v, %v", ref, err)
					return
				}
				refs[index] = ref
				var data [16]byte
				if count, err := client.ReadAt(ctx, ref, 0, data[:]); !errors.Is(err, io.EOF) || count != 1 || data[0] != payload[0] {
					t.Errorf("concurrent read: %v, %d, %v", data, count, err)
				}
			}()
		}
	}
	group.Wait()
	seen := make(map[omnistore.ChunkID]bool)
	for _, ref := range refs {
		if ref.ChunkID == 0 || seen[ref.ChunkID] {
			t.Errorf("missing or duplicate ID: %+v", ref)
		}
		seen[ref.ChunkID] = true
	}
}
