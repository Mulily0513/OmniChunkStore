//go:build integration

package sdk_e2e

import (
	"bytes"
	"context"
	"os"
	"testing"
	"time"

	omnistore "omnistorage/sdk/go"
)

func TestNodeLauncherPersistence(t *testing.T) {
	phase := os.Getenv("OMNISTORE_NODE_TEST_PHASE")
	if phase == "" {
		t.Skip("run the node launcher integration script")
	}
	client, err := omnistore.New(omnistore.Config{
		Monitors: []string{"127.0.0.1:3333"}, MaxRetries: 20,
		DialTimeout: 2 * time.Second, RequestTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	ref := omnistore.ChunkRef{PoolID: 1, ChunkID: "detached-osd-recovery"}
	payload := bytes.Repeat([]byte("detached OSD"), 512)
	if phase == "write" {
		if n, err := client.WriteAt(ctx, ref, 0, payload); err != nil || n != len(payload) {
			t.Fatalf("write = %d, %v", n, err)
		}
	}
	got := make([]byte, len(payload))
	if n, err := client.ReadAt(ctx, ref, 0, got); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("read = %d, %v, data matches=%v", n, err, bytes.Equal(got, payload))
	}
}
