//go:build integration

package omnistore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"omnistorage/sdk/go/internal/health"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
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
	protocol := transport.TCP
	if mode == "rdma" {
		protocol = transport.RDMA
	}
	var targets []routing.Target
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		targets, err = client.place(ctx, ref, "native_read")
		if err != nil || len(targets) != 3 {
			t.Fatalf("placement=%v error=%v", targets, err)
		}
		available := 0
		for _, target := range targets {
			for _, endpoint := range target.Endpoints {
				if endpoint.Transport == protocol && endpoint.Address != "" && endpoint.Port != 0 {
					available++
					break
				}
			}
		}
		if available == len(targets) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("phase %s: target Chunk %d lacks ready %s endpoints: %+v", phase, ref.ChunkID, mode, targets)
		case <-ticker.C:
			client.base.routing.Invalidate(pool)
		}
	}
	seen := map[int32]bool{}
	var damagedTarget routing.Target
	digest := sha256.Sum256(payload)
	expected := workloadReplicaExpectation{Dataset: "baseline", Ref: ref, Size: uint32(len(payload)), SHA256: hex.EncodeToString(digest[:])}
	for _, target := range targets {
		if target.OSDID < 1 || target.OSDID > 3 || seen[target.OSDID] || target.ImmutableCopies != 3 || target.ImmutableWriteAcks != 3 || target.Erasure.Supported() {
			t.Fatalf("unexpected replica: %+v", target)
		}
		seen[target.OSDID] = true
		if phase == "damaged" && target.OSDID == 3 {
			damagedTarget = target
			continue
		}
		if err := readWorkloadReplica(ctx, client, expected, target); err != nil {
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
		if damagedTarget.OSDID != 3 {
			t.Fatal("missing isolated corrupted replica")
		}
		if err := readWorkloadReplica(ctx, client, expected, damagedTarget); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("SDK fallback succeeded; replica verifier should still reject damaged OSD 3 with ErrCorrupt, got %v", err)
		}
		t.Log("WORKLOAD_REPLICA_VERIFIER_REJECTED_CORRUPTION_AFTER_SDK_FALLBACK")
	}
}
