package routing

import (
	"context"
	"testing"
	"time"

	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datatcp"
)

func TestResolveImmutableReadUsesPlacementForLegacyMode(t *testing.T) {
	cluster := ClusterMap{
		PGs: []PG{{PoolID: 1, Immutable: true, PrimaryShard: 2, Replicas: []int32{3, 4, 5}}},
		OSDs: map[int32]OSD{
			3: {Address: "127.0.0.1", In: true, Shards: map[uint32]Shard{2: {LegacyPort: 12000}}},
			4: {Address: "127.0.0.1", Up: true, In: true, Shards: map[uint32]Shard{2: {LegacyPort: 12001}}},
			5: {Address: "127.0.0.1", Up: true, In: true, Shards: map[uint32]Shard{2: {LegacyPort: 12002}}},
		},
	}
	client, err := New([]string{"unused"}, transport.NewDataRPC(datatcp.New(time.Second, time.Second, 0), nil))
	if err != nil {
		t.Fatal(err)
	}
	client.maps = map[uint64]cachedMap{1: {cluster: cluster, expires: time.Now().Add(time.Hour)}}
	client.leaders = map[pgKey]cachedTarget{{1, 0}: {
		target: Target{PoolID: 1, OSDID: 3, Immutable: true}, expires: time.Now().Add(time.Hour),
	}}
	ctx := context.Background()
	for _, test := range []struct {
		name     string
		excluded map[int32]struct{}
		want     int32
	}{
		{name: "first available", want: 4},
		{name: "skip failed", excluded: map[int32]struct{}{4: {}}, want: 5},
		{name: "exhausted", excluded: map[int32]struct{}{4: {}, 5: {}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			target, err := client.ResolveRead(ctx, 1, "object", test.excluded)
			if test.want == 0 && err != nil {
				return
			}
			if test.want == 0 || err != nil || target.OSDID != test.want || !target.Immutable {
				t.Fatalf("ResolveRead = %+v, %v; want replica %d", target, err, test.want)
			}
		})
	}
}
func TestResolveImmutableReplicasPreservesUnavailableMembers(t *testing.T) {
	cluster := ClusterMap{
		PGs: []PG{{PoolID: 1, Immutable: true, PrimaryShard: 2, Replicas: []int32{3, 4, 5}}},
		OSDs: map[int32]OSD{
			3: {Address: "127.0.0.1", Up: true, In: true, Shards: map[uint32]Shard{2: {LegacyPort: 12000}}},
			4: {Address: "127.0.0.1", Up: true, In: true, Shards: map[uint32]Shard{1: {LegacyPort: 12001}}},
		},
	}
	client := &Client{maps: map[uint64]cachedMap{1: {cluster: cluster, expires: time.Now().Add(time.Hour)}}}
	targets, err := client.ResolveImmutableReplicas(context.Background(), 1, "object")
	if err != nil || len(targets) != 3 {
		t.Fatalf("expected three authoritative members, got %+v: %v", targets, err)
	}
	if targets[0].OSDID != 3 || len(targets[0].Endpoints) != 1 || targets[0].Endpoints[0].Port != 12000 {
		t.Fatalf("did not resolve the authoritative shard: %+v", targets[0])
	}
	if targets[1].OSDID != 4 || len(targets[1].Endpoints) != 0 ||
		targets[2].OSDID != 5 || len(targets[2].Endpoints) != 0 {
		t.Fatalf("missing shard or OSD must not shrink membership or select another shard: %+v", targets)
	}
}
