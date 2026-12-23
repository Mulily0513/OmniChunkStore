//go:build integration

package sdk_e2e

import (
	"context"
	"encoding/json"
	"errors"
	omnistore "omnistorage/sdk/go"
	"os"
	"strings"
	"testing"
	"time"
)

func immutableMonitors() []string {
	if value := os.Getenv("OMNISTORE_E2E_MONITORS"); value != "" {
		return strings.Split(value, ",")
	}
	return []string{"omnistore-monitor-1:3333", "omnistore-monitor-2:3333", "omnistore-monitor-3:3333"}
}

func immutableLargeData() []byte {
	data := make([]byte, int(omnistore.MaxChunkSize))
	for i := range data {
		data[i] = byte((i*29 + i/4096*7) % 251)
	}
	return data
}

func TestDockerImmutableUnavailable(t *testing.T) {
	if os.Getenv("OMNISTORE_IMMUTABLE_UNAVAILABLE_CHECK") != "1" {
		t.Skip("runner must first stop one OSD")
	}
	encoded, err := os.ReadFile(os.Getenv("OMNISTORE_NATIVE_E2E_REFERENCES"))
	if err != nil {
		t.Fatal(err)
	}
	var refs struct{ Live, Deleted omnistore.NativeChunkRef }
	if err := json.Unmarshal(encoded, &refs); err != nil {
		t.Fatal(err)
	}
	client, err := omnistore.NewNative(omnistore.Config{
		Monitors: immutableMonitors(), DataTransport: os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"),
		DialTimeout: time.Second, RequestTimeout: time.Second, MaxRetries: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if info, err := client.StatChunk(ctx, refs.Live); err != nil || info.Size != omnistore.MaxChunkSize {
		t.Fatalf("backup stat while a replica is down: %+v, %v", info, err)
	}
	checkImmutableRead(t, ctx, client, refs.Live, immutableLargeData())
	for attempt := 0; attempt < 4; attempt++ {
		ref, err := client.PutChunk(ctx, refs.Live.PoolID, []byte("replica unavailable"))
		if ref.ChunkID != 0 || (!errors.Is(err, omnistore.ErrUnavailable) && !errors.Is(err, omnistore.ErrUnknownOutcome)) {
			t.Fatalf("Put while a required replica was stopped: %+v, %v", ref, err)
		}
	}
}
