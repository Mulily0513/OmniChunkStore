//go:build integration

package sdk_e2e

import (
	"bytes"
	"context"
	"errors"
	"os"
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

	ref := omnistore.ChunkRef{PoolID: 1, ChunkID: "go-sdk-e2e-" + time.Now().Format("20060102150405.000000000")}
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

	if err := client.Delete(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Stat(ctx, ref); !errors.Is(err, omnistore.ErrNotFound) {
		t.Fatalf("Stat after Delete = %v, want ErrNotFound", err)
	}
}
