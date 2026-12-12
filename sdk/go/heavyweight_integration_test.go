package omnistore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
)

func TestLiveHeavyweightPublicAPI(t *testing.T) {
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	if monitor == "" {
		t.Skip("requires an isolated three-replica Immutable cluster")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("set OMNISTORE_IMMUTABLE_TEST_POOL to the isolated pool ID")
	}
	registry := prometheus.NewRegistry()
	client, err := New(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), MaxRetries: 4,
		MetricsRegisterer: registry})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ref := ChunkRef{PoolID: pool, ChunkID: fmt.Sprintf("public-heavyweight-%d", time.Now().UnixNano())}
	if mutable := os.Getenv("OMNISTORE_MUTABLE_TEST_POOL"); mutable != "" {
		mutablePool, err := strconv.ParseUint(mutable, 10, 64)
		if err != nil || mutablePool == 0 || mutablePool == pool {
			t.Fatal("set OMNISTORE_MUTABLE_TEST_POOL to a distinct Mutable pool ID")
		}
		testLiveMutablePool(t, ctx, client, ChunkRef{PoolID: mutablePool, ChunkID: ref.ChunkID})
	}
	if object := os.Getenv("OMNISTORE_IMMUTABLE_TEST_OBJECT"); object != "" {
		ref.ChunkID = object
	}
	payload := []byte("public heavyweight client")
	for attempt := 0; attempt < 2; attempt++ {
		if err := client.PutChunk(ctx, ref, payload); err != nil {
			t.Fatalf("put attempt %d: %v", attempt, err)
		}
	}
	if err := client.PutChunk(ctx, ref, []byte("different")); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting put: %v", err)
	}
	if info, err := client.Stat(ctx, ref); err != nil || uint64(info.Size) != uint64(len(payload)) {
		t.Fatalf("stat: %+v, %v", info, err)
	}
	checkLiveListVisibility(t, ctx, client, ref, uint32(len(payload)), true)
	if body, err := client.ReadChunkInto(ctx, ref, 1, 5, nil); err != nil || string(body) != string(payload[1:6]) {
		t.Fatalf("range read: %q, %v", body, err)
	}
	if err := client.Delete(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if err := client.Delete(ctx, ref); err != nil {
		t.Fatalf("repeat delete: %v", err)
	}
	if _, err := client.Stat(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stat after delete: %v", err)
	}
	checkLiveListVisibility(t, ctx, client, ref, 0, false)
	if err := client.PutChunk(ctx, ref, payload); !errors.Is(err, ErrDeleted) {
		t.Fatalf("put after deletion: %v", err)
	}
	if os.Getenv("OMNISTORE_IMMUTABLE_TEST_CROSS_PG") == "1" {
		testLiveImmutablePagination(t, ctx, client, ref, payload)
	}
	for _, size := range []int{0, 4 << 20} {
		t.Run(fmt.Sprintf("immutable-size-%d", size), func(t *testing.T) {
			boundary := ref
			boundary.ChunkID += fmt.Sprintf("-size-%d", size)
			payload := make([]byte, size)
			for index := range payload {
				payload[index] = byte(index % 251)
			}
			if err := client.PutChunk(ctx, boundary, payload); err != nil {
				t.Fatalf("put: %v", err)
			}
			if info, err := client.Stat(ctx, boundary); err != nil || uint64(info.Size) != uint64(size) {
				t.Fatalf("stat: %+v, %v", info, err)
			}
			if body, err := client.ReadChunkInto(ctx, boundary, 0, uint32(size), nil); err != nil || !bytes.Equal(body, payload) {
				t.Fatalf("read: got %d bytes, want %d, error %v", len(body), size, err)
			}
			if err := client.Delete(ctx, boundary); err != nil {
				t.Fatalf("delete: %v", err)
			}
			if _, err := client.Stat(ctx, boundary); !errors.Is(err, ErrNotFound) {
				t.Fatalf("stat after delete: %v", err)
			}
		})
	}
	testLiveStaleEpoch(t, ctx, client, ref, payload)
	testLivePartialPut(t, ctx, client, ref, payload)
	checkLiveSDKMetrics(t, client)
}

func checkLiveSDKMetrics(t *testing.T, public Client) {
	t.Helper()
	metrics := public.(*client).metrics
	for _, operation := range []string{"put", "read", "stat", "list", "delete"} {
		request := &dto.Metric{}
		if err := metrics.requests.WithLabelValues(operation, "ok").Write(request); err != nil || request.GetCounter().GetValue() < 1 {
			t.Errorf("no successful SDK request metric for %q: %v", operation, err)
		}
		metric := metrics.stageDuration.WithLabelValues(operation, "data_rpc", "ok")
		var stage dto.Metric
		if err := metric.(prometheus.Histogram).Write(&stage); err != nil || stage.GetHistogram().GetSampleCount() < 1 {
			t.Errorf("no SDK data RPC samples for %q: %v", operation, err)
		}
	}
}

func liveReplicaTargets(t *testing.T, ctx context.Context, routes *routing.Client, ref ChunkRef) []routing.Target {
	t.Helper()
	placement, err := routes.Place(ctx, ref.PoolID, ref.ChunkID)
	if err != nil || !placement.Immutable() {
		t.Fatalf("resolve immutable %q: %v", ref.ChunkID, err)
	}
	targets := placement.Replicas()
	if len(targets) != 3 {
		t.Fatalf("expected three members, got %v", targets)
	}
	return targets
}

func testLivePartialPut(t *testing.T, ctx context.Context, public Client, ref ChunkRef, payload []byte) {
	t.Helper()
	sdk := public.(*client)
	ref.ChunkID += "-partial"
	targets := liveReplicaTargets(t, ctx, sdk.routing, ref)
	put := func(target routing.Target, data []byte) int32 {
		t.Helper()
		digest := sha256.Sum256(data)
		request := &datapb.ImmutableReplicaRequest{PoolId: ref.PoolID, PgId: target.PGID,
			ObjectName: []byte(ref.ChunkID), Epoch: immutable.Epoch, TargetOsd: target.OSDID,
			Operation: datapb.ImmutableReplicaRequest_PUT, Data: data, Sha256: digest[:]}
		reply := &datapb.WriteReply{}
		if err := sdk.transport.CallProto(ctx, target.Endpoints, "osd.internal_rpc_service_osd", "process_immutable_replica", request, reply); err != nil {
			t.Fatal(err)
		}
		return reply.GetState()
	}
	check := func(target routing.Target, want int32) {
		t.Helper()
		request := &datapb.ReadRequest{PoolId: ref.PoolID, PgId: target.PGID,
			ObjectName: []byte(ref.ChunkID), Length: uint64(len(payload)), ImmutableEpoch: immutable.Epoch}
		reply := &datapb.ReadReply{}
		err := sdk.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_read", request, reply)
		if err != nil || reply.GetState() != want || (want == 0 && !bytes.Equal(reply.GetData(), payload)) {
			t.Fatalf("OSD %d read: state %d, payload %q, err %v", target.OSDID, reply.GetState(), reply.GetData(), err)
		}
	}
	if state := put(targets[2], payload); state != 0 {
		t.Fatalf("single replica Put: %d", state)
	}
	check(targets[0], -int32(syscall.ENOENT))
	check(targets[1], -int32(syscall.ENOENT))
	check(targets[2], 0)
	if state := put(targets[2], []byte("conflicting local payload")); state != -int32(syscall.EEXIST) {
		t.Fatalf("local identity conflict: %d", state)
	}
	if got, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("backup read of partial Put: %q, %v", got, err)
	}
	if err := sdk.PutChunk(ctx, ref, payload); err != nil {
		t.Fatalf("retry partial Put: %v", err)
	}
	for _, target := range targets {
		check(target, 0)
	}
	if err := sdk.Delete(ctx, ref); err != nil {
		t.Fatal(err)
	}
	for _, target := range targets {
		check(target, -int32(syscall.ENOENT))
		if state := put(target, payload); state != -int32(syscall.ESTALE) {
			t.Fatalf("OSD %d accepted late Put: %d", target.OSDID, state)
		}
	}
}

func TestLiveImmutableChecksumRepair(t *testing.T) {
	phase := os.Getenv("OMNISTORE_IMMUTABLE_CHECKSUM_PHASE")
	if phase == "" {
		t.Skip("requires an isolated disk corruption fixture")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	public, err := New(Config{Monitors: []string{os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")},
		DataTransport: liveHeavyweightTransport(), MaxRetries: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ref := ChunkRef{PoolID: pool, ChunkID: "v1-checksum-repair"}
	payload := []byte("immutable-v1-checksum-fixture-f1e28053-9a59-4f69-a7a8-88b2d42c1dd1")
	if phase == "seed" {
		if err := public.PutChunk(ctx, ref, payload); err != nil {
			t.Fatal(err)
		}
		return
	}
	if phase != "repair" {
		t.Fatalf("unknown checksum phase %q", phase)
	}
	sdk := public.(*client)
	targets := liveReplicaTargets(t, ctx, sdk.routing, ref)
	corruptID, err := strconv.ParseInt(os.Getenv("OMNISTORE_IMMUTABLE_CORRUPT_OSD"), 10, 32)
	if err != nil {
		t.Fatal(err)
	}
	var corrupt routing.Target
	for _, target := range targets {
		if target.OSDID == int32(corruptID) {
			corrupt = target
		}
	}
	if corrupt.OSDID == 0 {
		t.Fatal("corrupted OSD is not a member")
	}
	readLocal := func(want int32) {
		t.Helper()
		request := &datapb.ReadRequest{PoolId: pool, PgId: corrupt.PGID,
			ObjectName: []byte(ref.ChunkID), Length: uint64(len(payload)), ImmutableEpoch: immutable.Epoch}
		reply := &datapb.ReadReply{}
		err := sdk.transport.CallProto(ctx, corrupt.Endpoints, dataRPCService, "process_read", request, reply)
		if err != nil || reply.GetState() != want || (want == 0 && !bytes.Equal(reply.GetData(), payload)) {
			t.Fatalf("corrupted OSD read: state %d, payload %q, err %v", reply.GetState(), reply.GetData(), err)
		}
	}
	readLocal(-int32(syscall.EILSEQ))
	if got, err := public.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("surviving copy: %q, %v", got, err)
	}
	if err := public.PutChunk(ctx, ref, payload); err != nil {
		t.Fatalf("repair by same-content replay: %v", err)
	}
	readLocal(0)
}

func testLiveImmutablePagination(t *testing.T, ctx context.Context, public Client, ref ChunkRef, payload []byte) {
	sdk := public.(*client)
	t.Helper()
	prefix := fmt.Sprintf("pagination-%d-", time.Now().UnixNano())
	var expected []string
	pgs := make(map[uint64]bool)
	for index := 0; index < 64 && (len(expected) < 3 || len(pgs) < 2); index++ {
		ref.ChunkID = fmt.Sprintf("%s%02d", prefix, index)
		if err := sdk.PutChunk(ctx, ref, payload); err != nil {
			t.Fatal(err)
		}
		if index == 2 {
			if err := sdk.Delete(ctx, ref); err != nil {
				t.Fatal(err)
			}
			continue
		}
		targets := liveReplicaTargets(t, ctx, sdk.routing, ref)
		pgs[uint64(targets[0].PGID)] = true
		expected = append(expected, ref.ChunkID)
	}
	if len(pgs) < 2 {
		t.Fatal("pagination fixture requires objects on at least two PGs")
	}
	marker := ""
	for offset := 0; offset < len(expected); offset += 2 {
		end := offset + 2
		if end > len(expected) {
			end = len(expected)
		}
		entries, more, next, err := sdk.ListChunks(ctx, ref.PoolID, prefix, marker, 2)
		if err != nil || len(entries) != end-offset || more != (end < len(expected)) {
			t.Fatalf("list after %q: entries=%+v more=%t error=%v", marker, entries, more, err)
		}
		for index, entry := range entries {
			if entry.ChunkID != expected[offset+index] || entry.Size != uint32(len(payload)) {
				t.Fatalf("list entry %+v, want %q (%d bytes)", entry, expected[offset+index], len(payload))
			}
		}
		if more && next != expected[end-1] {
			t.Fatalf("next marker %q, want %q", next, expected[end-1])
		}
		marker = next
	}
}

func checkLiveListVisibility(t *testing.T, ctx context.Context, client Client, ref ChunkRef, size uint32, visible bool) {
	t.Helper()
	entries, more, _, err := client.ListChunks(ctx, ref.PoolID, ref.ChunkID, "", 100)
	if err != nil || more {
		t.Fatalf("list %q: more=%t, err=%v", ref.ChunkID, more, err)
	}
	for _, entry := range entries {
		if entry.ChunkID != ref.ChunkID {
			continue
		}
		if !visible || entry.Size != size {
			t.Fatalf("unexpected listed entry for %q: %+v", ref.ChunkID, entry)
		}
		return
	}
	if visible {
		t.Fatalf("list did not include %q", ref.ChunkID)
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

func testLiveStaleEpoch(t *testing.T, ctx context.Context, public Client, ref ChunkRef, payload []byte) {
	t.Helper()
	sdk := public.(*client)
	ref.ChunkID += "-stale-epoch"
	if err := public.PutChunk(ctx, ref, payload); err != nil {
		t.Fatal(err)
	}
	targets := liveReplicaTargets(t, ctx, sdk.routing, ref)
	staleEpoch := uint64(0)
	for _, target := range targets {
		request := &datapb.ImmutableReplicaRequest{PoolId: ref.PoolID, PgId: target.PGID,
			ObjectName: []byte(ref.ChunkID), Epoch: staleEpoch, TargetOsd: target.OSDID, Operation: datapb.ImmutableReplicaRequest_DELETE}
		reply := &datapb.WriteReply{}
		if err := sdk.transport.CallProto(ctx, target.Endpoints, "osd.internal_rpc_service_osd", "process_immutable_replica", request, reply); err != nil || reply.GetState() != -int32(syscall.EAGAIN) {
			t.Fatalf("OSD %d stale-epoch removal: state=%d, %v", target.OSDID, reply.GetState(), err)
		}
	}
	if body, err := public.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || string(body) != string(payload) {
		t.Fatalf("stale-epoch request changed object: data=%q, %v", body, err)
	}
}

func liveHeavyweightTransport() string {
	if mode := os.Getenv("OMNISTORE_IMMUTABLE_TEST_TRANSPORT"); mode != "" {
		return mode
	}
	return "tcp"
}
