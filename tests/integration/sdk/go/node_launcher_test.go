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
	if phase != "write" && phase != "read" {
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

	for _, chunkID := range []string{"route-b", "route-a"} {
		ref := omnistore.ChunkRef{PoolID: pool, ChunkID: chunkID}
		payload := bytes.Repeat([]byte(chunkID), 512)
		if phase == "write" {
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
