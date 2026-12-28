package omnistore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
)

func TestLiveRDMAWriteInterruptedByOSDExit(t *testing.T) {
	barriers := liveBarriers(os.Getenv("OMNISTORE_RDMA_WRITE_TEST_BARRIERS"))
	if barriers == "" {
		t.Skip("requires an isolated three-OSD RDMA restart runner")
	}
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if monitor == "" || err != nil || pool == 0 || liveHeavyweightTransport() != "rdma" {
		t.Fatal("requires an isolated RDMA monitor and 3/3 pool ID")
	}
	client, err := NewNative(Config{Monitors: []string{monitor}, DataTransport: "rdma", MaxRetries: 0, RequestTimeout: 8 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	sdk := client.(*nativeClient)
	ctx, cancel := context.WithTimeout(context.Background(), 65*time.Second)
	defer cancel()
	waitReady := func() {
		t.Helper()
		probe := NativeChunkRef{PoolID: pool, ChunkID: ^ChunkID(0)}
		for {
			sdk.base.routing.Invalidate(pool)
			targets, err := sdk.place(ctx, probe, "native_read")
			if err == nil && len(targets) == 3 {
				ready := true
				for _, target := range targets {
					stat := immutable.NativeRequest(target, uint64(probe.ChunkID), datapb.NativeChunkRequest_STAT)
					var reply datapb.NativeChunkReply
					err = sdk.call(ctx, target, stat, &reply, "native_read", "stat")
					if reply.GetState() != -int32(syscall.ENOENT) {
						ready = false
						break
					}
				}
				if ready {
					return
				}
			}
			select {
			case <-ctx.Done():
				t.Fatalf("replicas did not load the test PG: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	payload := bytes.Repeat([]byte{0x92, 0x76, 0x34, 0x11}, 1<<20)
	phase := os.Getenv("OMNISTORE_RDMA_WRITE_TEST_PHASE")
	intentPath := filepath.Join(string(barriers), "abandoned-intent.json")
	if phase == "verify-client-exit" {
		waitReady()
		var first NativeWriteAttempt
		encoded, err := os.ReadFile(intentPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(encoded, &first); err != nil {
			t.Fatal(err)
		}
		if first.Ref.PoolID != pool || first.Ref.ChunkID == 0 || first.AttemptID == ([16]byte{}) {
			t.Fatalf("invalid persisted intent: %+v", first)
		}
		targets, err := sdk.place(ctx, first.Ref, "native_read")
		if err != nil || len(targets) != 3 {
			t.Fatalf("abandoned write placement has %d targets: %v", len(targets), err)
		}
		for _, target := range targets {
			if target.OSDID != 1 {
				if err := readLiveRDMAWriteReplica(ctx, sdk, first.Ref, target, payload); err != nil {
					t.Fatalf("surviving replica %d after client exit: %v", target.OSDID, err)
				}
			}
		}
		verifyLiveRDMAWriteRecovery(t, ctx, sdk, first, payload)
		return
	}
	if phase != "" && phase != "client-exit" {
		t.Fatalf("unexpected write fault phase %q", phase)
	}
	waitReady()
	warm, err := client.PutChunk(ctx, pool, payload)
	if err != nil {
		t.Fatalf("warm all replica connections: %v", err)
	}
	if err := client.DeleteChunk(ctx, warm); err != nil {
		t.Fatal(err)
	}
	barriers.signal(t, "client-ready")
	barriers.wait(t, ctx, "peer-paused")
	registered := make(chan NativeWriteAttempt, 1)
	type writeResult struct {
		ref NativeChunkRef
		err error
	}
	finished := make(chan writeResult, 1)
	go func() {
		ref, err := sdk.PutChunkWithIntent(ctx, pool, payload, func(_ context.Context, intent NativeWriteAttempt) error {
			if phase == "client-exit" {
				encoded, err := json.Marshal(intent)
				if err != nil {
					return err
				}
				if err := os.WriteFile(intentPath, encoded, 0600); err != nil {
					return err
				}
			}
			registered <- intent
			return nil
		})
		finished <- writeResult{ref, err}
	}()
	var first NativeWriteAttempt
	select {
	case first = <-registered:
	case result := <-finished:
		t.Fatalf("write returned before intent: %+v", result)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	targets, err := sdk.place(ctx, first.Ref, "native_read")
	if err != nil || len(targets) != 3 || targets[0].ImmutableCopies != 3 || targets[0].ImmutableWriteAcks != 3 || targets[0].Erasure.Supported() {
		t.Fatalf("expected Replication(3,3), placement=%v error=%v", targets, err)
	}
	var survivors []routing.Target
	for _, target := range targets {
		if target.OSDID != 1 {
			survivors = append(survivors, target)
		}
	}
	if len(survivors) != 2 {
		t.Fatal("placement must include the fault target OSD 1")
	}
	for _, target := range survivors {
		for {
			err = readLiveRDMAWriteReplica(ctx, sdk, first.Ref, target, payload)
			if err == nil {
				break
			}
			select {
			case result := <-finished:
				t.Fatalf("write returned before killing OSD 1: %+v", result)
			case <-ctx.Done():
				t.Fatalf("OSD %d did not serve first attempt: %v", target.OSDID, err)
			case <-time.After(25 * time.Millisecond):
			}
		}
	}
	select {
	case result := <-finished:
		t.Fatalf("write returned before removing the paused OSD: %+v", result)
	default:
	}
	barriers.signal(t, "survivors-persisted")
	if phase == "client-exit" {
		select {
		case result := <-finished:
			t.Fatalf("write returned before writer SIGKILL: %+v", result)
		case <-ctx.Done():
			t.Fatal("writer was not killed while the write was in progress")
		}
	}
	barriers.wait(t, ctx, "peer-killed")
	select {
	case result := <-finished:
		if !errors.Is(result.err, ErrUnknownOutcome) || result.ref != (NativeChunkRef{}) {
			t.Fatalf("interrupted write must not publish a reference: %+v", result)
		}
		t.Logf("two replicas retained the bytes; interrupted write returned %v without a reference", result.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	barriers.signal(t, "failure-observed")
	barriers.wait(t, ctx, "peer-restarted")
	waitReady()
	verifyLiveRDMAWriteRecovery(t, ctx, sdk, first, payload)
}

func verifyLiveRDMAWriteRecovery(t *testing.T, ctx context.Context, sdk *nativeClient, first NativeWriteAttempt, payload []byte) {
	t.Helper()
	pool := first.Ref.PoolID
	var retry NativeWriteAttempt
	ref, err := sdk.PutChunkWithIntent(ctx, pool, payload, func(_ context.Context, intent NativeWriteAttempt) error {
		retry = intent
		return nil
	})
	if err != nil || ref != retry.Ref || ref == first.Ref || retry.AttemptID == first.AttemptID {
		t.Fatalf("retry must publish a fresh identity: ref=%+v error=%v", ref, err)
	}
	if err := sdk.ReclaimChunkAttempt(ctx, first); err != nil {
		t.Fatal(err)
	}
	verifyLiveReclaimFence(t, ctx, sdk, first, payload)
	targets, err := sdk.place(ctx, ref, "native_read")
	if err != nil || len(targets) != 3 {
		t.Fatalf("retry placement has %d targets: %v", len(targets), err)
	}
	for _, target := range targets {
		if err := readLiveRDMAWriteReplica(ctx, sdk, ref, target, payload); err != nil {
			t.Fatalf("retry on OSD %d: %v", target.OSDID, err)
		}
	}
	if err := sdk.DeleteChunk(ctx, ref); err != nil {
		t.Fatal(err)
	}
}

func readLiveRDMAWriteReplica(ctx context.Context, sdk *nativeClient, ref NativeChunkRef, target routing.Target, payload []byte) error {
	request := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_READ)
	request.Length = uint64(len(payload))
	var reply datapb.NativeChunkReply
	if err := sdk.call(ctx, target, request, &reply, "native_read", "read"); err != nil {
		return err
	}
	if !bytes.Equal(reply.Data, payload) {
		return fmt.Errorf("OSD %d: payload differs (%d bytes)", target.OSDID, len(reply.Data))
	}
	return nil
}
