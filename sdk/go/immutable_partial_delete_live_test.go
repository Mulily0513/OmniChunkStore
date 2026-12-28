//go:build integration

package omnistore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
)

func TestLiveImmutablePartialDelete(t *testing.T) {
	phase := os.Getenv("OMNISTORE_TEST_PARTIAL_DELETE_PHASE")
	if phase == "" {
		t.Skip("requires an isolated three-replica crash runner")
	}
	mode := os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT")
	monitors := os.Getenv("OMNISTORE_E2E_MONITORS")
	path := os.Getenv("OMNISTORE_TEST_PARTIAL_DELETE_REF")
	if (mode != "tcp" && mode != "rdma") || monitors == "" || path == "" {
		t.Fatal("requires an explicit transport, monitors and a reference path")
	}
	var baseline struct{ Live NativeChunkRef }
	readJSON := func(path string, value interface{}) {
		t.Helper()
		encoded, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(encoded, value); err != nil {
			t.Fatal(err)
		}
	}
	readJSON(os.Getenv("OMNISTORE_NATIVE_E2E_REFERENCES"), &baseline)
	if !validNativeRef(baseline.Live) {
		t.Fatal("invalid baseline reference")
	}
	client, err := NewNative(Config{Monitors: strings.Split(monitors, ","), DataTransport: mode, RequestTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	sdk := client.(*nativeClient)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("partially deleted chunk\x00"), 2048)
	var ref NativeChunkRef
	if phase == "prepare" {
		ref, err = client.PutChunk(ctx, baseline.Live.PoolID, payload)
		if err != nil || !validNativeRef(ref) || ref == baseline.Live {
			t.Fatalf("prepare distinct chunk: %+v %v", ref, err)
		}
		encoded, err := json.Marshal(ref)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, encoded, 0600); err != nil {
			t.Fatal(err)
		}
		return
	}
	readJSON(path, &ref)
	if !validNativeRef(ref) || ref.PoolID != baseline.Live.PoolID || ref == baseline.Live {
		t.Fatalf("invalid partial-delete reference: %+v", ref)
	}
	targets, err := sdk.place(ctx, ref, "native_read")
	if err != nil || len(targets) != 3 || targets[0].ImmutableCopies != 3 || targets[0].ImmutableWriteAcks != 3 || targets[0].Erasure.Supported() {
		t.Fatalf("expected Replication(3,3), placement=%v error=%v", targets, err)
	}
	seen := map[int32]bool{}
	for _, target := range targets {
		if target.OSDID < 1 || target.OSDID > 3 || seen[target.OSDID] {
			t.Fatalf("unexpected replica: %+v", target)
		}
		seen[target.OSDID] = true
	}
	assertAbsent := func(index int) {
		t.Helper()
		target := targets[index]
		request := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_STAT)
		var reply datapb.NativeChunkReply
		if err := sdk.call(ctx, target, request, &reply, "native_stat", "stat"); !errors.Is(mapWireError(err), ErrNotFound) {
			t.Fatalf("OSD %d: expected persisted deletion, got %v", target.OSDID, err)
		}
	}
	switch phase {
	case "outage":
		if err := client.DeleteChunk(ctx, ref); !errors.Is(err, ErrUnavailable) && !errors.Is(err, ErrUnknownOutcome) {
			t.Fatalf("Delete with a required replica down must not return success: %v", err)
		}
		for index, target := range targets {
			if target.OSDID != 3 {
				assertAbsent(index)
			}
		}
	case "recover":
		for index, target := range targets {
			if target.OSDID != 3 {
				assertAbsent(index)
				continue
			}
			if err := readLiveRDMAWriteReplica(ctx, sdk, ref, target, payload); err != nil {
				t.Fatalf("required replica did not retain the original payload before retry: %v", err)
			}
		}
		for retry := 0; retry < 2; retry++ {
			if err := client.DeleteChunk(ctx, ref); err != nil {
				t.Fatalf("idempotent Delete retry %d: %v", retry, err)
			}
		}
		for index := range targets {
			assertAbsent(index)
		}
	default:
		t.Fatalf("unexpected partial Delete phase %q", phase)
	}
}
