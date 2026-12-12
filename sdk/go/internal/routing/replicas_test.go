package routing

import (
	"context"
	"testing"
	"time"
)

func TestPlacementPreservesImmutableSnapshotAndUnavailableMembers(t *testing.T) {
	cluster := ClusterMap{
		PGs: []PG{{PoolID: 1, Immutable: true, ShardID: 2, Replicas: []int32{3, 4, 5}}},
		OSDs: map[int32]OSD{
			3: {Address: "127.0.0.1", Up: true, In: true, Shards: map[uint32]Shard{2: {LegacyPort: 12000}}},
			4: {Address: "127.0.0.1", Up: true, In: true, Shards: map[uint32]Shard{1: {LegacyPort: 12001}}},
		},
	}
	client := &Client{maps: map[uint64]cachedMap{1: {cluster: cluster, expires: time.Now().Add(time.Hour)}}}
	placement, err := client.Place(context.Background(), 1, "object")
	if err != nil || !placement.Immutable() {
		t.Fatalf("immutable placement: %+v, %v", placement, err)
	}
	client.Invalidate(1)
	targets := placement.Replicas()
	if len(targets) != 3 {
		t.Fatalf("expected three authoritative members from the original snapshot, got %+v", targets)
	}
	if targets[0].OSDID != 3 || len(targets[0].Endpoints) != 1 || targets[0].Endpoints[0].Port != 12000 {
		t.Fatalf("did not resolve the authoritative shard: %+v", targets[0])
	}
	if targets[1].OSDID != 4 || len(targets[1].Endpoints) != 0 ||
		targets[2].OSDID != 5 || len(targets[2].Endpoints) != 0 {
		t.Fatalf("missing shard or OSD must not shrink membership or select another shard: %+v", targets)
	}
}
