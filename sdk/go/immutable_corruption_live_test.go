//go:build integration

package omnistore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"omnistorage/sdk/go/internal/health"
)

func TestLiveImmutableCorruptReplica(t *testing.T) {
	phase := os.Getenv("OMNISTORE_TEST_CORRUPTION_PHASE")
	if phase == "" {
		t.Skip("requires an isolated three-replica disk fixture")
	}
	mode := os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT")
	monitors := os.Getenv("OMNISTORE_E2E_MONITORS")
	path := os.Getenv("OMNISTORE_TEST_CORRUPTION_REF")
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_NATIVE_E2E_POOL_ID"), 10, 64)
	if err != nil || pool == 0 || path == "" || monitors == "" || (mode != "tcp" && mode != "rdma") {
		t.Fatal("requires an explicit pool, reference file, Monitor and transport")
	}
	registry := prometheus.NewRegistry()
	api, err := NewNative(Config{Monitors: strings.Split(monitors, ","), DataTransport: mode, MetricsRegisterer: registry})
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close()
	client := api.(*nativeClient)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("OMNI-DISK-CORRUPTION-FIXTURE-2026"), 128)
	var ref NativeChunkRef
	if phase == "prepare" {
		ref, err = api.PutChunk(ctx, pool, payload)
		if err != nil || !validNativeRef(ref) {
			t.Fatalf("fixture write: %+v %v", ref, err)
		}
		encoded, err := json.Marshal(ref)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, encoded, 0600); err != nil {
			t.Fatal(err)
		}
	} else {
		encoded, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(encoded, &ref); err != nil || !validNativeRef(ref) || ref.PoolID != pool {
			t.Fatalf("invalid reference %+v: %v", ref, err)
		}
	}
	if phase != "prepare" && phase != "damaged" && phase != "restored" {
		t.Fatalf("invalid disk phase %q", phase)
	}
	targets, err := client.place(ctx, ref, "native_read")
	if err != nil || len(targets) != 3 {
		t.Fatalf("placement=%v error=%v", targets, err)
	}
	seen := map[int32]bool{}
	for _, target := range targets {
		if target.OSDID < 1 || target.OSDID > 3 || seen[target.OSDID] || target.ImmutableCopies != 3 || target.ImmutableWriteAcks != 3 || target.Erasure.Supported() {
			t.Fatalf("unexpected replica: %+v", target)
		}
		seen[target.OSDID] = true
		err := readLiveRDMAWriteReplica(ctx, client, ref, target, payload)
		if phase == "damaged" && target.OSDID == 3 {
			if !errors.Is(mapWireError(err), ErrCorrupt) {
				t.Fatalf("damaged OSD %d: expected checksum rejection, got %v", target.OSDID, err)
			}
			t.Logf("OSD %d rejected damaged bytes for chunk %d", target.OSDID, ref.ChunkID)
			continue
		}
		if err != nil {
			t.Fatalf("healthy OSD %d: %v", target.OSDID, err)
		}
		if phase == "damaged" {
			request, admitted := client.health.Begin(target.OSDID, health.Read, uint64(len(payload)), time.Now(), false)
			if !admitted {
				t.Fatalf("cannot establish read preference for OSD %d", target.OSDID)
			}
			defer func() { request.Finish(time.Now(), health.Neutral) }()
		}
	}
	if phase == "damaged" {
		got := make([]byte, len(payload))
		if count, err := api.ReadAt(ctx, ref, 0, got); err != nil || count != len(payload) || !bytes.Equal(got, payload) {
			t.Fatalf("failover read: n=%d err=%v matches=%t", count, err, bytes.Equal(got, payload))
		}
		assertReplicaReadAttempts(t, registry, map[string]float64{"initial": 1, "backup": 0, "failover": 1})
	}
}
