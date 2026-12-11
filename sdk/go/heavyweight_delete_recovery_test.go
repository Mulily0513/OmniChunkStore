package omnistore

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
)

func TestLiveImmutableAutomaticDeleteRecovery(t *testing.T) {
	phase := os.Getenv("OMNISTORE_IMMUTABLE_DELETE_PHASE")
	if phase == "" {
		t.Skip("requires an isolated cluster with an offline replica and a restarted Monitor")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("set OMNISTORE_IMMUTABLE_TEST_POOL to the isolated pool ID")
	}
	public, err := New(Config{Monitors: []string{os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")}, DataTransport: liveHeavyweightTransport()})
	if err != nil {
		t.Fatal(err)
	}
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ref := ChunkRef{PoolID: pool, ChunkID: "automatic-delete-recovery"}
	payload := []byte("automatic delete fixture")
	sdk := public.(*client)
	switch phase {
	case "write":
		if err := public.PutChunk(ctx, ref, payload); err != nil {
			t.Fatal(err)
		}
	case "interrupt":
		deleteCtx, cancelDelete := context.WithTimeout(ctx, 3*time.Second)
		err := public.Delete(deleteCtx, ref)
		cancelDelete()
		if err == nil {
			t.Fatal("delete succeeded with a replica stopped")
		}
		if err := public.PutChunk(ctx, ref, payload); !errors.Is(err, ErrDeleted) {
			t.Fatalf("delete intent did not fence Put: %v", err)
		}
	case "verify":
		targets, err := sdk.routing.ResolveImmutableReplicas(ctx, pool, ref.ChunkID)
		if err != nil {
			t.Fatal(err)
		}
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			decision, err := sdk.routing.QueryImmutableDecision(ctx, pool, targets[0].PGID, immutablePlacementEpoch, ref.ChunkID)
			if err == nil && decision.GetState() == monitorpb.ImmutableDecisionResult_DELETED {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("Monitor did not finish deletion without another Delete: %v", err)
			case <-ticker.C:
			}
		}
		if _, err := public.ReadChunk(ctx, ref, 0, uint32(len(payload))); !errors.Is(err, ErrNotFound) {
			t.Fatalf("read after automatic delete: %v", err)
		}
		if err := public.PutChunk(ctx, ref, payload); !errors.Is(err, ErrDeleted) {
			t.Fatalf("put after automatic delete: %v", err)
		}
	default:
		t.Fatalf("unknown delete phase %q", phase)
	}
}
