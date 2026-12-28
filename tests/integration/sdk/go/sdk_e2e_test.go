//go:build integration

package sdk_e2e

import (
	"bytes"
	"context"
	"errors"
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
	client, err := omnistore.New(omnistore.Config{
		Monitors:       monitors,
		DataTransport:  os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"),
		DialTimeout:    2 * time.Second,
		RequestTimeout: 5 * time.Second,
		// The first PG election may still be converging immediately after the
		// regression harness observes the PG as active. Keep the E2E check
		// tolerant of that normal transient leader change.
		MaxRetries: 20,
	})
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

	if err := client.Delete(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Stat(ctx, ref); !errors.Is(err, omnistore.ErrNotFound) {
		t.Fatalf("Stat after Delete = %v, want ErrNotFound", err)
	}
}
