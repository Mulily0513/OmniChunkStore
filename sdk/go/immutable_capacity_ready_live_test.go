//go:build integration

package omnistore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
)

func TestLiveImmutableRDMAReplicasReady(t *testing.T) {
	if os.Getenv("OMNISTORE_TEST_RDMA_REPLICA_PROBE") != "1" {
		t.Skip("requires an isolated two-PG RDMA replication lab")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_NATIVE_E2E_POOL_ID"), 10, 64)
	monitor := os.Getenv("OMNISTORE_E2E_MONITORS")
	if err != nil || pool == 0 || monitor == "" || os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT") != "rdma" {
		t.Fatal("requires a pool and the guest's strict RDMA endpoints")
	}
	client, err := NewNative(Config{Monitors: []string{monitor}, DataTransport: "rdma", RequestTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	sdk := client.(*nativeClient)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	probe := func() error {
		sdk.base.routing.Invalidate(pool)
		ready := make(map[uint64]bool, 2)
		for offset := ChunkID(0); offset < 32 && len(ready) < 2; offset++ {
			ref := NativeChunkRef{PoolID: pool, ChunkID: ^offset}
			targets, err := sdk.place(ctx, ref, "native_stat")
			if err != nil || len(targets) != 3 {
				return fmt.Errorf("expected three targets: %v (%v)", targets, err)
			}
			pg := targets[0].PGID
			if ready[pg] {
				continue
			}
			for _, target := range targets {
				stat := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_STAT)
				var reply datapb.NativeChunkReply
				if err := sdk.call(ctx, target, stat, &reply, "native_stat", "stat"); !errors.Is(mapWireError(err), ErrNotFound) {
					return fmt.Errorf("PG %d on OSD %d not ready: %v", pg, target.OSDID, err)
				}
			}
			ready[pg] = true
		}
		if len(ready) != 2 {
			return fmt.Errorf("probed only %d of 2 PGs", len(ready))
		}
		return nil
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		err := probe()
		if err == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("every replica did not serve an RDMA probe: %v", err)
		case <-ticker.C:
		}
	}
}
