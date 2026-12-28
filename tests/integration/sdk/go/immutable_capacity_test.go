//go:build integration

package sdk_e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	omnistore "omnistorage/sdk/go"
)

// These tests use a separate, small, disposable pool. Full capacity must not
// be simulated by dropping replies or relaxing the durable-ACK contract.
func capacityClient(t *testing.T, phase string) (omnistore.NativeClient, context.Context) {
	t.Helper()
	if os.Getenv("OMNISTORE_IMMUTABLE_CAPACITY_PHASE") != phase {
		t.Skip("dedicated capacity cluster required")
	}
	connections := 0
	if value := os.Getenv("OMNISTORE_SDK_CONNECTIONS_PER_OSD"); value != "" {
		var err error
		connections, err = strconv.Atoi(value)
		if err != nil || connections < 1 || connections > 64 {
			t.Fatalf("invalid connection limit %q", value)
		}
	}
	t.Logf("connections-per-osd=%d (0=SDK default)", connections)
	client, err := omnistore.NewNative(omnistore.Config{
		DataTransport: os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"),
		Monitors: immutableMonitors(), DialTimeout: 2 * time.Second,
		RequestTimeout: 2 * time.Second, MaxRetries: 0,
		ConnectionsPerOSD: connections,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	t.Cleanup(cancel)
	return client, ctx
}

func capacityData(id string) []byte {
	// Exercise every cluster on restart, not just the first few bytes of an
	// allocated 4 MiB blob. The on-disk allocation limit is unchanged.
	seed := []byte("durable capacity payload: " + id)
	size := int(omnistore.MaxChunkSize)
	return bytes.Repeat(seed, (size+len(seed)-1)/len(seed))[:size]
}

type capacityACK struct {
	Ref  omnistore.NativeChunkRef
	Seed string
}

type capacityHistory struct {
	Acknowledged []capacityACK
	Tombstone    omnistore.NativeChunkRef
}

func TestDockerImmutableCapacityFill(t *testing.T) {
	client, ctx := capacityClient(t, "fill")
	manifest := os.Getenv("OMNISTORE_IMMUTABLE_CAPACITY_HISTORY")
	if manifest == "" {
		t.Fatal("capacity history path is required")
	}
	tombstone, err := client.PutChunk(ctx, 1, capacityData("capacity-tombstone"))
	if err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteChunk(ctx, tombstone); err != nil {
		t.Fatal(err)
	}
	var acknowledged []capacityACK
	consecutiveFailures := 0
	for i := 0; i < 1024 && consecutiveFailures < 16; i++ {
		id := fmt.Sprintf("capacity-new-%04d", i)
		ref, err := client.PutChunk(ctx, 1, capacityData(id))
		switch {
		case err == nil:
			acknowledged = append(acknowledged, capacityACK{Ref: ref, Seed: id})
			consecutiveFailures = 0
		case errors.Is(err, omnistore.ErrUnavailable):
			// The shell also requires actual ENOSPC in the OSD logs. Network
			// unavailability alone must not produce a vacuous passing test.
			consecutiveFailures++
		case errors.Is(err, omnistore.ErrDeleted):
			t.Fatalf("fresh ID %s mislabeled as permanent tombstone: %v", id, err)
		default:
			t.Fatalf("unexpected capacity rejection for %s: %v", id, err)
		}
	}
	if len(acknowledged) < 32 || consecutiveFailures != 16 {
		t.Fatalf("capacity was not reached: ACKs=%d consecutive failures=%d", len(acknowledged), consecutiveFailures)
	}
	encoded, err := json.Marshal(capacityHistory{Acknowledged: acknowledged, Tombstone: tombstone})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifest, encoded, 0600); err != nil {
		t.Fatal(err)
	}
	t.Logf("capacity reached; saved %d durable ACKs, rejected 16 fresh IDs without ErrDeleted", len(acknowledged))
}

func TestDockerImmutableCapacityRestart(t *testing.T) {
	client, ctx := capacityClient(t, "restart")
	encoded, err := os.ReadFile(os.Getenv("OMNISTORE_IMMUTABLE_CAPACITY_HISTORY"))
	if err != nil {
		t.Fatal(err)
	}
	var history capacityHistory
	if err := json.Unmarshal(encoded, &history); err != nil || len(history.Acknowledged) < 32 || history.Tombstone.ChunkID == 0 {
		t.Fatalf("invalid ACK history: %v count=%d", err, len(history.Acknowledged))
	}
	// Never retry Put on these acknowledged identities: that could repair and
	// hide data loss. Verify the original bytes and sizes after all-OSD SIGKILL.
	for _, ack := range history.Acknowledged {
		ref, id := ack.Ref, ack.Seed
		want := capacityData(id)
		info, err := client.StatChunk(ctx, ref)
		if err != nil || info.Size != uint32(len(want)) {
			t.Fatalf("ACKed %s lost/incorrect after restart: %+v %v", id, info, err)
		}
		got := make([]byte, len(want))
		n, err := client.ReadAt(ctx, ref, 0, got)
		if err != nil || n != len(want) || !bytes.Equal(got, want) {
			t.Fatalf("ACKed %s corrupted after restart: n=%d err=%v", id, n, err)
		}
	}
	if _, err := client.StatChunk(ctx, history.Tombstone); !errors.Is(err, omnistore.ErrNotFound) {
		t.Fatalf("tombstone resurrected after restart: %v", err)
	}
	t.Logf("verified all %d durable ACKs and tombstone after full-capacity crash/restart", len(history.Acknowledged))
}
