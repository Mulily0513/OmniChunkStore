package omnistore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
)

func TestLiveHeavyweightPublicAPI(t *testing.T) {
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	if monitor == "" {
		t.Skip("requires an isolated Immutable cluster")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("requires a dedicated Immutable pool ID")
	}
	registry := prometheus.NewRegistry()
	public, err := NewNative(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(),
		MaxRetries: 4, MetricsRegisterer: registry})
	if err != nil {
		t.Fatal(err)
	}
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("write once\x00"), 4097)
	ref, err := public.PutChunk(ctx, pool, payload)
	if err != nil {
		t.Fatal(err)
	}
	sdk := public.(*nativeClient)
	targets, err := sdk.place(ctx, ref, "native_read")
	if err != nil {
		t.Fatal(err)
	}
	if configured := os.Getenv("OMNISTORE_IMMUTABLE_TEST_REPLICAS"); configured != "" {
		if expected, err := strconv.Atoi(configured); err != nil || len(targets) != expected {
			t.Fatalf("placement has %d replicas, wanted %s", len(targets), configured)
		}
	}
	for _, target := range targets {
		read := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_READ)
		read.Length = uint64(len(payload))
		var contents datapb.NativeChunkReply
		if err := sdk.call(ctx, target, read, &contents, "native_read", "read"); err != nil || !bytes.Equal(contents.Data, payload) {
			t.Fatalf("OSD %d: did not find the acknowledged payload: %v", target.OSDID, err)
		}
		request := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_DELETE)
		request.Epoch = 0
		reply := &datapb.NativeChunkReply{}
		err := sdk.base.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_native_chunk", request, reply)
		if err != nil || reply.GetState() != -int32(syscall.EAGAIN) {
			t.Fatalf("OSD %d accepted stale epoch: state=%d, %v", target.OSDID, reply.GetState(), err)
		}
	}
	data := make([]byte, len(payload))
	if count, err := public.ReadAt(ctx, ref, 0, data); err != nil || count != len(payload) || !bytes.Equal(data, payload) {
		t.Fatalf("read after stale epoch: count=%d, err=%v", count, err)
	}
	if err := public.DeleteChunk(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := public.StatChunk(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stat after deletion: %v", err)
	}
	metrics, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, metric := range metrics {
		if metric.GetName() == "omnistore_sdk_request_size_bytes" {
			return
		}
	}
	t.Fatal("request size metrics not registered")
}

func TestLiveQuorumClientExitAndRepair(t *testing.T) {
	phase := os.Getenv("OMNISTORE_QUORUM_TEST_PHASE")
	if phase == "" {
		t.Skip("requires an isolated three-replica quorum cluster")
	}
	poolID, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	refFile := os.Getenv("OMNISTORE_QUORUM_TEST_REF_FILE")
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	if err != nil || poolID == 0 || refFile == "" || monitor == "" {
		t.Fatal("requires an isolated monitor, quorum pool and reference file")
	}
	public, err := NewNative(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), MaxRetries: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("quorum payload\x00"), 8192)
	sdk := public.(*nativeClient)
	if phase == "write" {
		ref, err := sdk.PutChunkWithIntent(ctx, poolID, payload, func(_ context.Context, attempt NativeWriteAttempt) error {
			return os.WriteFile(refFile+".intent", []byte(strconv.FormatUint(uint64(attempt.Ref.ChunkID), 10)), 0600)
		})
		if err != nil {
			t.Fatal(err)
		}
		for index := range payload {
			payload[index] = 0
		}
		if err := os.WriteFile(refFile, []byte(strconv.FormatUint(uint64(ref.ChunkID), 10)), 0600); err != nil {
			t.Fatal(err)
		}
		t.Logf("durable quorum returned for chunk %d; killing the writer without closing the SDK", ref.ChunkID)
		t.Fatal(syscall.Kill(os.Getpid(), syscall.SIGKILL))
	}
	text, err := os.ReadFile(refFile)
	if err != nil {
		t.Fatal(err)
	}
	chunkID, err := strconv.ParseUint(string(text), 10, 64)
	if err != nil || chunkID == 0 {
		t.Fatalf("invalid persisted reference: %q", text)
	}
	ref := NativeChunkRef{PoolID: poolID, ChunkID: ChunkID(chunkID)}
	if phase == "read" {
		buffer := make([]byte, len(payload))
		if count, err := public.ReadAt(ctx, ref, 0, buffer); err != nil || count != len(payload) || !bytes.Equal(buffer, payload) {
			t.Fatalf("read after writer exit and OSD loss: count=%d, err=%v", count, err)
		}
		return
	}
	if phase != "repair" {
		t.Fatalf("unknown phase %q", phase)
	}
	for {
		sdk.base.routing.Invalidate(poolID)
		targets, err := sdk.place(ctx, ref, "native_read")
		if err == nil && len(targets) == 3 && targets[0].ImmutableWriteAcks == 2 {
			for _, target := range targets {
				request := immutable.NativeRequest(target, chunkID, datapb.NativeChunkRequest_READ)
				request.Length = uint64(len(payload))
				var reply datapb.NativeChunkReply
				err = sdk.call(ctx, target, request, &reply, "native_read", "read")
				if err != nil {
					err = fmt.Errorf("OSD %d: %w", target.OSDID, err)
					break
				}
				if !bytes.Equal(reply.Data, payload) {
					t.Fatalf("OSD %d returned incorrect repaired content", target.OSDID)
				}
			}
			if err == nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("three replicas did not converge: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err := public.DeleteChunk(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := public.StatChunk(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stat after quorum delete: %v", err)
	}
}

func TestLiveMutableCachedLeaderFailover(t *testing.T) {
	if os.Getenv("OMNISTORE_MUTABLE_TEST_KILL_LEADER") != "1" {
		t.Skip("requires an isolated three-replica Mutable cluster")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_MUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("requires a dedicated Mutable pool ID")
	}
	sdk, err := New(Config{Monitors: []string{os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")}, DataTransport: liveHeavyweightTransport(), MaxRetries: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ref := ChunkRef{PoolID: pool, ChunkID: "mutable-cached-leader-failover"}
	payload := []byte("acknowledged before leader exit")
	if count, err := sdk.WriteAt(ctx, ref, 0, payload); err != nil || count != len(payload) {
		t.Fatalf("initial write: %d, %v", count, err)
	}
	routes := sdk.(*client).routing
	leader, err := routes.Resolve(ctx, pool, ref.ChunkID)
	if err != nil || leader.Immutable || leader.OSDID <= 0 {
		t.Fatalf("resolve cached leader: %+v, %v", leader, err)
	}
	key := fmt.Sprintf("OMNISTORE_IMMUTABLE_TEST_OSD_%d_PID", leader.OSDID)
	pid, err := strconv.Atoi(os.Getenv(key))
	if err != nil || pid <= 1 {
		t.Fatalf("set %s to the isolated leader process ID", key)
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		t.Fatal(err)
	}
	if err := process.Kill(); err != nil {
		t.Fatal(err)
	}
	for attempt := 1; ; attempt++ {
		body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload)))
		if err == nil {
			if string(body) != string(payload) {
				t.Fatalf("read after leader exit: %q", body)
			}
			t.Logf("read recovered after %d SDK call(s), killed OSD %d", attempt, leader.OSDID)
			newPayload := []byte("acknowledged by the replacement leader")
			if count, err := sdk.WriteAt(ctx, ref, uint32(len(payload)), newPayload); err != nil || count != len(newPayload) {
				t.Fatalf("write after leader exit: %d, %v", count, err)
			}
			want := append(payload, newPayload...)
			if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(want))); err != nil || !bytes.Equal(body, want) {
				t.Fatalf("read back write after leader exit: %q, %v", body, err)
			}
			return
		}
		if ctx.Err() != nil || (!errors.Is(err, ErrUnavailable) && !errors.Is(err, ErrNotLeader)) {
			t.Fatalf("read after leader exit: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func testLiveMutablePool(t *testing.T, ctx context.Context, client Client, ref ChunkRef) {
	t.Helper()
	payload := []byte("mutable raft write")
	if count, err := client.WriteAt(ctx, ref, 0, payload); err != nil || count != len(payload) {
		t.Fatalf("mutable write: %d, %v", count, err)
	}
	if info, err := client.Stat(ctx, ref); err != nil || uint64(info.Size) != uint64(len(payload)) {
		t.Fatalf("mutable stat: %+v, %v", info, err)
	}
	if body, err := client.ReadChunkInto(ctx, ref, 0, uint32(len(payload)), nil); err != nil || string(body) != string(payload) {
		t.Fatalf("mutable read: %q, %v", body, err)
	}
	if err := client.Delete(ctx, ref); err != nil {
		t.Fatalf("mutable delete: %v", err)
	}
	if _, err := client.Stat(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("mutable stat after delete: %v", err)
	}
}

func liveHeavyweightTransport() string {
	if mode := os.Getenv("OMNISTORE_IMMUTABLE_TEST_TRANSPORT"); mode != "" {
		return mode
	}
	return "tcp"
}
