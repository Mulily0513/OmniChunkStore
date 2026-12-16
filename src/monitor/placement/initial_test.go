package placement

import (
	"context"
	"testing"
)

func TestInitialRespectsFailureDomainsAndShardBounds(t *testing.T) {
	domains := [][]OSD{
		{{ID: 1, ShardCount: 2}, {ID: 2, ShardCount: 2}},
		{{ID: 3, ShardCount: 2}},
		{{ID: 4, ShardCount: 2}},
		{{ID: 5, ShardCount: 2}},
	}
	domainOf := map[int]int{1: 0, 2: 0, 3: 1, 4: 2, 5: 3}
	pgs, err := Initial(context.Background(), domains, 64, 3, 2)
	if err != nil || len(pgs) != 64 {
		t.Fatalf("initial placement: count=%d err=%v", len(pgs), err)
	}
	for i, pg := range pgs {
		if len(pg.OSDs) != 3 || pg.Shard >= 2 {
			t.Fatalf("PG %d has invalid layout %+v", i, pg)
		}
		seen := make(map[int]bool)
		for _, id := range pg.OSDs {
			domain, ok := domainOf[id]
			if !ok || seen[domain] {
				t.Fatalf("PG %d repeats or invents a failure domain: %+v", i, pg)
			}
			seen[domain] = true
		}
	}
}

func TestInitialRejectsUnavailableFailureDomain(t *testing.T) {
	ctx := context.Background()
	domains := [][]OSD{{{ID: 1, ShardCount: 2}}, {{ID: 2, ShardCount: 1}}}
	if _, err := Initial(ctx, domains, 8, 3, 2); err == nil {
		t.Fatal("accepted a policy larger than available failure domains")
	}
	if _, err := Initial(ctx, domains, 8, 2, 2); err == nil {
		t.Fatal("accepted a failure domain without a compatible Shard layout")
	}
}
