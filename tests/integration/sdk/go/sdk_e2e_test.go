//go:build integration

package sdk_e2e

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	omnistore "omnistorage/sdk/go"
)

func TestDockerClusterGoSDK(t *testing.T) {
	if os.Getenv("OMNISTORE_GO_SDK_E2E") != "1" {
		t.Skip("set OMNISTORE_GO_SDK_E2E=1 to run against the Docker cluster")
	}

	monitors := []string{"omnistore-monitor-1:3333", "omnistore-monitor-2:3333", "omnistore-monitor-3:3333"}
	if configured := os.Getenv("OMNISTORE_E2E_MONITORS"); configured != "" {
		monitors = strings.Split(configured, ",")
	}
	config := omnistore.Config{
		Monitors:       monitors,
		DataTransport:  os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"),
		DialTimeout:    2 * time.Second,
		RequestTimeout: 5 * time.Second,
		// The first PG election may still be converging immediately after the
		// regression harness observes the PG as active. Keep the E2E check
		// tolerant of that normal transient leader change.
		MaxRetries: 20,
	}
	client, err := omnistore.New(config)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	poolID := uint64(1)
	if configured := os.Getenv("OMNISTORE_E2E_POOL_ID"); configured != "" {
		poolID, err = strconv.ParseUint(configured, 10, 64)
		if err != nil || poolID == 0 {
			t.Fatalf("invalid Mutable E2E pool ID %q: %v", configured, err)
		}
	}
	ref := omnistore.ChunkRef{PoolID: poolID, ChunkID: "go-sdk-e2e-" + time.Now().Format("20060102150405.000000000")}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	payload := []byte("OmniStore Go SDK Docker E2E")
	const offset = uint32(4096)
	if n, err := client.WriteAt(ctx, ref, offset, payload); err != nil || n != len(payload) {
		t.Fatalf("WriteAt = %d, %v", n, err)
	}

	got := make([]byte, len(payload))
	if n, err := client.ReadAt(ctx, ref, offset, got); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("ReadAt = %d, %v, data=%q", n, err, got)
	}

	info, err := client.Stat(ctx, ref)
	if err != nil || info.Size != offset+uint32(len(payload)) {
		t.Fatalf("Stat = %+v, %v", info, err)
	}
	hole := make([]byte, offset)
	if count, err := client.ReadAt(ctx, ref, 0, hole); err != nil || count != len(hole) || !bytes.Equal(hole, make([]byte, offset)) {
		t.Fatalf("sparse prefix read = %d, %v", count, err)
	}
	checkMutableBoundaries(t, ctx, client, ref)

	// The BlobStore read helper is shared with Mutable, including unaligned
	// write read/modify/write. Exercise disjoint buffers across three cluster
	// boundaries and verify that the patch preserves all surrounding bytes.
	large := make([]byte, int(omnistore.MaxChunkSize))
	for i := range large {
		large[i] = byte(i % 251)
	}
	if n, err := client.WriteAt(ctx, ref, 0, large); err != nil || n != len(large) {
		t.Fatalf("cross-cluster WriteAt = %d, %v", n, err)
	}
	checkLarge := func() {
		t.Helper()
		read := make([]byte, len(large))
		if n, err := client.ReadAt(ctx, ref, 0, read); err != nil || n != len(large) || !bytes.Equal(read, large) {
			t.Fatalf("cross-cluster ReadAt = %d, %v, data matches=%v", n, err, bytes.Equal(read, large))
		}
	}
	checkLarge()
	const patchOffset = uint32(1<<20 - 7)
	patch := bytes.Repeat([]byte{0xc3}, 1<<20+19)
	if n, err := client.WriteAt(ctx, ref, patchOffset, patch); err != nil || n != len(patch) {
		t.Fatalf("unaligned cross-cluster WriteAt = %d, %v", n, err)
	}
	copy(large[int(patchOffset):], patch)
	checkLarge()
	t.Log("Mutable full and unaligned read/modify/write across BlobStore clusters verified")

	other, err := omnistore.New(config)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	for round, overlap := range []bool{false, true} {
		offsets := [2]uint32{4079, 12301}
		if overlap {
			offsets[1] = 5129
		}
		payloads := [2][]byte{bytes.Repeat([]byte{0x12 + byte(round)}, 4097), bytes.Repeat([]byte{0x8e}, 4093)}
		start := make(chan struct{})
		results := make(chan error, 2)
		for index, writer := range []omnistore.Client{client, other} {
			go func(index int, writer omnistore.Client) {
				<-start
				count, err := writer.WriteAt(ctx, ref, offsets[index], payloads[index])
				if err == nil && count != len(payloads[index]) {
					err = fmt.Errorf("writer %d: short write (%d bytes)", index, count)
				}
				results <- err
			}(index, writer)
		}
		close(start)
		for range payloads {
			if err := <-results; err != nil {
				t.Fatalf("concurrent overwrite (overlap=%v): %v", overlap, err)
			}
		}
		if expected, valid := validOverwriteOrder(ctx, other, ref, large, offsets, payloads); valid {
			large = expected
		} else {
			t.Fatalf("overlap=%v: readback does not match a legal write order", overlap)
		}
	}

	if err := client.Delete(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Stat(ctx, ref); !errors.Is(err, omnistore.ErrNotFound) {
		t.Fatalf("Stat after Delete = %v, want ErrNotFound", err)
	}
}

func checkMutableBoundaries(t *testing.T, ctx context.Context, client omnistore.Client, base omnistore.ChunkRef) {
	t.Helper()
	ref := omnistore.ChunkRef{PoolID: base.PoolID, ChunkID: base.ChunkID + "-bounds"}
	if _, err := client.ReadAt(ctx, ref, 0, make([]byte, 1)); !errors.Is(err, omnistore.ErrNotFound) {
		t.Fatalf("read nonexistent chunk: %v", err)
	}
	for _, size := range []int{0, 1, 4096, 32768, 128 << 10, 1 << 20} {
		payload := bytes.Repeat([]byte{byte(size >> 12), byte(size), 0xa7}, (size+2)/3)[:size]
		if count, err := client.WriteAt(ctx, ref, 0, payload); err != nil || count != size {
			t.Fatalf("WriteAt size=%d: %d, %v", size, count, err)
		}
		got := make([]byte, size)
		if count, err := client.ReadAt(ctx, ref, 0, got); err != nil || count != size || !bytes.Equal(got, payload) {
			t.Fatalf("ReadAt size=%d: %d, %v, equal=%v", size, count, err, bytes.Equal(got, payload))
		}
	}
	if _, err := client.WriteAt(ctx, ref, omnistore.MaxChunkSize+1, nil); !errors.Is(err, omnistore.ErrOutOfRange) {
		t.Fatalf("invalid write offset: %v", err)
	}
	if _, err := client.WriteAt(ctx, ref, omnistore.MaxChunkSize-1, []byte{1, 2}); !errors.Is(err, omnistore.ErrOutOfRange) {
		t.Fatalf("cross-chunk write: %v", err)
	}
	if _, err := client.ReadChunk(ctx, ref, 0, omnistore.MaxChunkSize+1); !errors.Is(err, omnistore.ErrOutOfRange) {
		t.Fatalf("invalid read length: %v", err)
	}
	if _, err := client.ReadChunk(ctx, ref, omnistore.MaxChunkSize-1, 2); !errors.Is(err, omnistore.ErrOutOfRange) {
		t.Fatalf("cross-chunk read: %v", err)
	}
	if err := client.Delete(ctx, ref); err != nil {
		t.Fatal(err)
	}
}

func validOverwriteOrder(ctx context.Context, reader omnistore.Client, ref omnistore.ChunkRef, initial []byte, offsets [2]uint32, payloads [2][]byte) ([]byte, bool) {
	actual := make([]byte, len(initial))
	if count, err := reader.ReadAt(ctx, ref, 0, actual); err != nil || count != len(actual) {
		return nil, false
	}
	for _, order := range [][2]int{{0, 1}, {1, 0}} {
		expected := bytes.Clone(initial)
		for _, index := range order {
			copy(expected[offsets[index]:], payloads[index])
		}
		if bytes.Equal(actual, expected) {
			return actual, true
		}
	}
	return nil, false
}
