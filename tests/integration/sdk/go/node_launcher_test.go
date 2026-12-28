//go:build integration

package sdk_e2e

import (
	"bytes"
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	omnistore "omnistorage/sdk/go"
)

func TestNodeLauncherPersistence(t *testing.T) {
	phase := os.Getenv("OMNISTORE_NODE_TEST_PHASE")
	if phase == "" {
		t.Skip("run the node launcher integration script")
	}
	if phase != "write" && phase != "read" && phase != "no-majority" && phase != "quorum-write" && phase != "quorum-read" {
		t.Fatalf("unexpected persistence test phase %q", phase)
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_NODE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatalf("invalid persistence test pool %d: %v", pool, err)
	}
	monitors := []string{"127.0.0.1:3333"}
	if configured := os.Getenv("OMNISTORE_E2E_MONITORS"); configured != "" {
		monitors = strings.Split(configured, ",")
	}
	client, err := omnistore.New(omnistore.Config{
		Monitors: monitors, DataTransport: os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"), MaxRetries: 20,
		DialTimeout: 2 * time.Second, RequestTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if phase == "no-majority" {
		ref := omnistore.ChunkRef{PoolID: pool, ChunkID: "no-majority-" + time.Now().Format("20060102150405.000000000")}
		probe, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		written, err := client.WriteAt(probe, ref, 0, bytes.Repeat([]byte{0x7e}, 4096))
		if err == nil || written != 0 {
			t.Fatalf("write without a majority acknowledged %d bytes: %v", written, err)
		}
		t.Logf("write without majority was not acknowledged: %v", err)
		return
	}

	for _, chunkID := range []string{"route-b", "route-a"} {
		ref := omnistore.ChunkRef{PoolID: pool, ChunkID: chunkID}
		pattern := chunkID
		if phase == "quorum-write" || phase == "quorum-read" {
			pattern = strings.ToUpper(pattern)
		}
		payload := bytes.Repeat([]byte(pattern), 512)
		if phase == "write" || phase == "quorum-write" {
			if n, err := client.WriteAt(ctx, ref, 0, payload); err != nil || n != len(payload) {
				t.Fatalf("write %s = %d, %v", chunkID, n, err)
			}
		}
		got := make([]byte, len(payload))
		if n, err := client.ReadAt(ctx, ref, 0, got); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
			t.Fatalf("read %s = %d, %v, data matches=%v", chunkID, n, err, bytes.Equal(got, payload))
		}
	}
}
