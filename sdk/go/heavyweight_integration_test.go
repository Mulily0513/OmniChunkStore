package omnistore

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"omnistorage/sdk/go/internal/immutable"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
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
	client, err := New(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), MaxRetries: 4})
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
	if _, err := client.Stat(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stat after delete: %v", err)
	}
	checkLiveListVisibility(t, ctx, client, ref, 0, false)
	if err := client.PutChunk(ctx, ref, payload); !errors.Is(err, ErrDeleted) {
		t.Fatalf("put after deletion: %v", err)
	}
	testLiveRecoverPublication(t, ctx, client, monitor, ref, payload)
	testLiveConflictingPuts(t, ctx, client, monitor, ref)
	if os.Getenv("OMNISTORE_IMMUTABLE_TEST_KILL_PRIMARY") == "1" {
		testLiveBackupRead(t, ctx, client, ref, payload)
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

func testLiveConflictingPuts(t *testing.T, ctx context.Context, first Client, monitor string, ref ChunkRef) {
	t.Helper()
	second, err := New(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), MaxRetries: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	ref.ChunkID += "-concurrent"
	type result struct {
		payload string
		err     error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for index, writer := range []Client{first, second} {
		payload := fmt.Sprintf("writer-%d", index)
		go func(writer Client, payload string) {
			<-start
			results <- result{payload: payload, err: writer.PutChunk(ctx, ref, []byte(payload))}
		}(writer, payload)
	}
	close(start)
	var winner string
	conflicts := 0
	for attempt := 0; attempt < 2; attempt++ {
		outcome := <-results
		switch {
		case outcome.err == nil:
			winner = outcome.payload
		case errors.Is(outcome.err, ErrConflict):
			conflicts++
		default:
			t.Errorf("unexpected put error for %q: %v", outcome.payload, outcome.err)
		}
	}
	if winner == "" || conflicts != 1 {
		t.Fatalf("expected one successful writer and one conflict, got winner=%q conflicts=%d", winner, conflicts)
	}
	for _, reader := range []Client{first, second} {
		body, err := reader.ReadChunk(ctx, ref, 0, uint32(len(winner)))
		if err != nil || string(body) != winner {
			t.Fatalf("expected committed winner %q, got %q, %v", winner, body, err)
		}
	}
}

func testLiveRecoverPublication(t *testing.T, ctx context.Context, public Client, monitor string, ref ChunkRef, payload []byte) {
	t.Helper()
	sdk := public.(*client)
	ref.ChunkID += "-recover"
	targets, err := sdk.routing.ResolveImmutableReplicas(ctx, ref.PoolID, ref.ChunkID)
	if err != nil {
		t.Fatal(err)
	}
	if err := immutable.ReserveAndPrepare(ctx, sdk.routing, sdk.transport, ref.PoolID, immutablePlacementEpoch, ref.ChunkID, payload); err != nil {
		t.Fatal(err)
	}
	checkLiveListVisibility(t, ctx, public, ref, 0, false)
	if err := sdk.routing.CommitImmutable(ctx, ref.PoolID, targets[0].PGID, immutablePlacementEpoch, ref.ChunkID, sha256.Sum256(payload), uint32(len(payload))); err != nil {
		t.Fatal(err)
	}
	recovery, err := New(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport()})
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()
	if body, err := recovery.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || string(body) != string(payload) {
		t.Fatalf("read recovery of committed, unpublished object: %q, %v", body, err)
	}
	checkLiveListVisibility(t, ctx, recovery, ref, uint32(len(payload)), true)
}

func testLiveBackupRead(t *testing.T, ctx context.Context, public Client, ref ChunkRef, payload []byte) {
	t.Helper()
	sdk := public.(*client)
	ref.ChunkID += "-backup"
	if err := sdk.PutChunk(ctx, ref, payload); err != nil {
		t.Fatal(err)
	}
	interrupted := ref
	interrupted.ChunkID += "-delete-interrupted"
	if err := sdk.PutChunk(ctx, interrupted, payload); err != nil {
		t.Fatal(err)
	}
	targets, err := sdk.routing.ResolveImmutableReplicas(ctx, ref.PoolID, ref.ChunkID)
	if err != nil || len(targets) != 3 {
		t.Fatalf("expected three replicas: %+v, %v", targets, err)
	}
	key := fmt.Sprintf("OMNISTORE_IMMUTABLE_TEST_OSD_%d_PID", targets[0].OSDID)
	pid, err := strconv.Atoi(os.Getenv(key))
	if err != nil || pid <= 1 {
		t.Fatalf("set %s to the isolated primary process ID", key)
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		t.Fatal(err)
	}
	if err := process.Kill(); err != nil {
		t.Fatal(err)
	}
	if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || string(body) != string(payload) {
		t.Fatalf("backup read after primary exit: %q, %v", body, err)
	}
	if err := sdk.Delete(ctx, interrupted); err == nil {
		t.Fatal("delete succeeded without every replica")
	}
	decision, err := sdk.routing.QueryImmutableDecision(ctx, ref.PoolID, targets[0].PGID, immutablePlacementEpoch, interrupted.ChunkID)
	if err != nil || decision.GetState() != monitorpb.ImmutableDecisionResult_COMMITTED {
		t.Fatalf("failed delete changed the global decision: %+v, %v", decision, err)
	}
	if err := sdk.routing.DeleteImmutableDecision(ctx, ref.PoolID, targets[0].PGID, immutablePlacementEpoch, ref.ChunkID); err != nil {
		t.Fatal(err)
	}
	if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); !errors.Is(err, ErrNotFound) || len(body) != 0 {
		t.Fatalf("backup read after durable delete decision: %q, %v", body, err)
	}
}

func TestLiveHeavyweightResumeDelete(t *testing.T) {
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	object := os.Getenv("OMNISTORE_IMMUTABLE_TEST_OBJECT")
	if monitor == "" || object == "" {
		t.Skip("requires the interrupted-delete fixture and a restarted primary")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("set OMNISTORE_IMMUTABLE_TEST_POOL to the isolated pool ID")
	}
	public, err := New(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), MaxRetries: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ref := ChunkRef{PoolID: pool, ChunkID: object + "-backup-delete-interrupted"}
	if _, err := public.Stat(ctx, ref); err != nil {
		t.Fatalf("interrupted object on the restarted primary: %v", err)
	}
	if err := public.Delete(ctx, ref); err != nil {
		t.Fatalf("resume delete: %v", err)
	}
	if _, err := public.Stat(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stat after resumed delete: %v", err)
	}
	if err := public.PutChunk(ctx, ref, []byte("public heavyweight client")); !errors.Is(err, ErrDeleted) {
		t.Fatalf("put after resumed delete: %v", err)
	}
}

func liveHeavyweightTransport() string {
	if mode := os.Getenv("OMNISTORE_IMMUTABLE_TEST_TRANSPORT"); mode != "" {
		return mode
	}
	return "tcp"
}
