//go:build integration

package sdk_e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"strconv"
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
	poolID := uint64(2)
	if configured := os.Getenv("OMNISTORE_NATIVE_E2E_POOL_ID"); configured != "" {
		poolID, err = strconv.ParseUint(configured, 10, 64)
		if err != nil || poolID == 0 {
			t.Fatalf("invalid native E2E pool ID %q: %v", configured, err)
		}
	}
	payload := immutableLargeData()
	var refs struct {
		Live, Deleted omnistore.NativeChunkRef
		Size          uint32
		SHA256        [sha256.Size]byte
		CRC32C        uint32
	}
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
		refs.Live, err = client.PutChunk(ctx, poolID, payload)
		if err != nil || refs.Live.ChunkID == 0 {
			t.Fatalf("native Put: %+v %v", refs.Live, err)
		}
		refs.Deleted, err = client.PutChunk(ctx, poolID, nil)
		if err != nil || refs.Deleted.ChunkID == 0 || refs.Deleted == refs.Live {
			t.Fatalf("native empty Put: %+v %v", refs.Deleted, err)
		}
		if info, err := client.StatChunk(ctx, refs.Deleted); err != nil || info.Size != 0 {
			t.Fatalf("empty chunk stat: %+v, %v", info, err)
		}
		checkImmutableBoundaries(t, ctx, client, poolID, payload)
		checkImmutableIntentReclaim(t, ctx, client, poolID)
		if err := client.DeleteChunk(ctx, refs.Deleted); err != nil {
			t.Fatal(err)
		}
		if err := client.DeleteChunk(ctx, refs.Deleted); err != nil {
			t.Fatalf("idempotent Delete: %v", err)
		}
		checkConcurrentImmutableWrites(t, ctx, cfg, poolID)
		refs.Size = uint32(len(payload))
		refs.SHA256 = sha256.Sum256(payload)
		refs.CRC32C = crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli))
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
	if !restart && os.Getenv("OMNISTORE_E2E_REQUIRE_SPLIT") == "1" {
		checkImmutableWriteLease(t, ctx, cfg, poolID, payload)
		checkPageLeaseReservations(t, ctx, cfg, refs.Live, payload)
	}
	if restart {
		if err := client.DeleteChunk(ctx, refs.Live); err != nil {
			t.Fatal(err)
		}
		if _, err := client.StatChunk(ctx, refs.Live); !errors.Is(err, omnistore.ErrNotFound) {
			t.Fatalf("deleted native data remains visible after restart: %v", err)
		}
	}
}

func checkImmutableBoundaries(t *testing.T, ctx context.Context, client omnistore.NativeClient, poolID uint64, payload []byte) {
	t.Helper()
	for _, size := range []int{1, 4096, 32767, 32768, 32769, 128 << 10, 1 << 20, len(payload) - 1} {
		ref, err := client.PutChunk(ctx, poolID, payload[:size])
		if err != nil || ref.ChunkID == 0 {
			t.Fatalf("Put %d bytes: %+v, %v", size, ref, err)
		}
		read := make([]byte, size)
		if count, err := client.ReadAt(ctx, ref, 0, read); err != nil || count != size || !bytes.Equal(read, payload[:size]) {
			t.Fatalf("read %d bytes: count=%d, err=%v", size, count, err)
		}
		if err := client.DeleteChunk(ctx, ref); err != nil {
			t.Fatalf("delete %d-byte chunk: %v", size, err)
		}
		if _, err := client.ReadAt(ctx, ref, 0, read[:1]); !errors.Is(err, omnistore.ErrNotFound) {
			t.Fatalf("read deleted %d-byte chunk: %v", size, err)
		}
	}
	if ref, err := client.PutChunk(ctx, poolID, make([]byte, len(payload)+1)); ref.ChunkID != 0 || !errors.Is(err, omnistore.ErrInvalidArgument) {
		t.Fatalf("oversize Put: %+v, %v", ref, err)
	}
}

func checkImmutableIntentReclaim(t *testing.T, ctx context.Context, client omnistore.NativeClient, poolID uint64) {
	t.Helper()
	intent := client.(omnistore.NativeIntentClient)
	var attempts []omnistore.NativeWriteAttempt
	payload := []byte("unpublished write intent")
	ref, err := intent.PutChunkWithIntent(ctx, poolID, payload, func(_ context.Context, attempt omnistore.NativeWriteAttempt) error {
		attempts = append(attempts, attempt)
		return nil
	})
	if err != nil || len(attempts) != 1 || attempts[0].Ref != ref {
		t.Fatalf("expected one registered write intent for %+v, got %+v, err=%v", ref, attempts, err)
	}
	read := make([]byte, len(payload))
	if count, err := intent.ReadAt(ctx, ref, 0, read); err != nil || count != len(payload) || !bytes.Equal(read, payload) {
		t.Fatalf("read data written with intent: count=%d, err=%v", count, err)
	}
	if err := intent.ReclaimChunkAttempt(ctx, attempts[0]); err != nil {
		t.Fatalf("reclaim unpublished write: %v", err)
	}
	if _, err := intent.StatChunk(ctx, ref); !errors.Is(err, omnistore.ErrNotFound) {
		t.Fatalf("reclaimed attempt remains visible: %v", err)
	}
}

func checkPageLeaseReservations(t *testing.T, ctx context.Context, cfg omnistore.Config, ref omnistore.NativeChunkRef, payload []byte) {
	t.Helper()
	cfg.NativePayloadSlots = 4
	client, err := omnistore.NewNative(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	reader := client.(omnistore.NativePageLeaseClient)
	if shared := reader.SharedReadLeaseSlots(); shared != 2 {
		t.Fatalf("shared slots = %d; want 2", shared)
	}
	const size = 1 << 20
	var retained [][]byte
	for index := 0; index < 3; index++ {
		lease, err := reader.ReadPageLease(ctx, ref, uint32(index), size)
		if err != nil || lease == nil {
			t.Fatalf("page lease %d: %v", index, err)
		}
		defer lease.Close()
		if lease.NativeBacked() != (index < 2) {
			t.Fatalf("page lease %d used the wrong reservation", index)
		}
		if lease.NativeSlotUnavailable() != (index == 2) {
			t.Fatalf("page lease %d reported unexpected slot availability", index)
		}
		data, release, err := lease.TakeBytes()
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		if index == 2 {
			release()
		}
		retained = append(retained, data)
	}
	short, err := client.(omnistore.NativeLeaseClient).ReadLease(ctx, ref, 0, size)
	if err != nil || short == nil {
		t.Fatalf("short read under shared-slot pressure: %v", err)
	}
	defer short.Close()
	if !short.(omnistore.PageReadLease).NativeBacked() {
		t.Fatal("short read did not use its reserved Native slot")
	}
	writer := client.(omnistore.NativeWriteBuilderClient)
	if rejected, err := writer.AcquireWriteBuilder(ctx, size); !errors.Is(err, omnistore.ErrUnavailable) || rejected != nil {
		if rejected != nil {
			rejected.Close()
		}
		t.Fatalf("long-lived write builder used a reserved slot: %v", err)
	}
	write, err := writer.AcquireWriteBuffer(ctx, size)
	if err != nil {
		t.Fatalf("write under read-slot pressure: %v", err)
	}
	defer write.Close()
	if err := write.WithWritableBytes(func(data []byte) error { copy(data, payload[:size]); return nil }); err != nil {
		t.Fatal(err)
	}
	written, err := writer.PutChunkLease(ctx, ref.PoolID, write, size)
	if err != nil || written.ChunkID == 0 {
		t.Fatalf("write with read slots held: %+v %v", written, err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	for index, data := range retained {
		if !bytes.Equal(data, payload[index:index+size]) {
			t.Fatalf("page data changed after client close: %d", index)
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
	const readLimit = 7
	for index := 0; index < readLimit; index++ {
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
		if leasedBytes != (readLimit+1)*leaseSize {
			t.Fatalf("native read leased bytes: got %.0f, want %d", leasedBytes, (readLimit+1)*leaseSize)
		}
		writer := client.(omnistore.NativeWriteLeaseClient)
		reserved, err := writer.AcquireWriteBuffer(ctx, 1)
		if err != nil {
			t.Fatalf("read leases starved the writer: %v", err)
		}
		defer reserved.Close()
		extra, err := writer.AcquireWriteBuffer(ctx, 1)
		if extra != nil {
			extra.Close()
		}
		if extra != nil || !errors.Is(err, omnistore.ErrUnavailable) {
			t.Fatalf("write lease limit: %v", err)
		}
	}
	retained, release, err := leases[0].(omnistore.TransferableReadLease).TakeBytes()
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	leases[0].Close()
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(retained, payload[:leaseSize]) {
		t.Fatal("transferred read lease corrupted after closing client")
	}
	for index, lease := range leases[1:] {
		index++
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

func checkImmutableWriteLease(t *testing.T, ctx context.Context, cfg omnistore.Config, poolID uint64, payload []byte) {
	t.Helper()
	registry := prometheus.NewRegistry()
	cfg.MetricsRegisterer = registry
	cfg.NativePayloadSlots = 3
	client, err := omnistore.NewNative(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	writer := client.(omnistore.NativeWriteLeaseClient)
	lease, err := writer.AcquireWriteBuffer(ctx, uint32(len(payload)))
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	if err := lease.WithWritableBytes(func(data []byte) error { copy(data, payload); return nil }); err != nil {
		t.Fatal(err)
	}
	var registered omnistore.NativeChunkRef
	ref, err := writer.PutChunkLeaseWithIntent(ctx, poolID, lease, uint32(len(payload)-19), func(_ context.Context, attempt omnistore.NativeWriteAttempt) error {
		registered = attempt.Ref
		if attempt.OSDIDs[0] == attempt.OSDIDs[1] || attempt.OSDIDs[1] == attempt.OSDIDs[2] || attempt.OSDIDs[0] == attempt.OSDIDs[2] {
			t.Errorf("duplicate replica in intent: %+v", attempt)
		}
		return nil
	})
	if err != nil || ref != registered || ref.ChunkID == 0 {
		t.Fatalf("lease put did not commit registered intent: %+v %+v %v", ref, registered, err)
	}
	if err := lease.WithWritableBytes(func([]byte) error { return nil }); !errors.Is(err, omnistore.ErrInvalidArgument) {
		t.Fatalf("submitted lease still writable: %v", err)
	}
	checkImmutableRead(t, ctx, client, ref, payload[:len(payload)-19])
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var copied, leased float64
	for _, family := range families {
		if family.GetName() != "omnistore_sdk_payload_path_bytes_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				switch label.GetValue() {
				case "native_prepare_copy":
					copied = metric.GetCounter().GetValue()
				case "native_write_lease":
					leased = metric.GetCounter().GetValue()
				}
			}
		}
	}
	if copied != 0 || leased != float64(len(payload)-19) {
		t.Fatalf("lease write: copied=%.0f leased=%.0f", copied, leased)
	}
}

func checkConcurrentImmutableWrites(t *testing.T, ctx context.Context, cfg omnistore.Config, poolID uint64) {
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
				ref, err := client.PutChunk(ctx, poolID, payload)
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
