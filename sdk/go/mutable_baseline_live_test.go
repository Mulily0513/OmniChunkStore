//go:build integration

package omnistore

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"omnistorage/sdk/go/internal/routing"
)

func TestLiveMutableBaselineKeys(t *testing.T) {
	path := os.Getenv("OMNISTORE_TEST_MUTABLE_BASELINE_KEYS")
	if path == "" {
		t.Skip("requires an isolated Mutable workload")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_TEST_MUTABLE_BASELINE_POOL"), 10, 64)
	monitors := os.Getenv("OMNISTORE_E2E_MONITORS")
	mode := os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT")
	if err != nil || pool == 0 || monitors == "" || mode != "tcp" && mode != "rdma" {
		t.Fatal("requires an explicit pool, Monitor and strict data transport")
	}
	client, err := newClient(Config{Monitors: strings.Split(monitors, ","), DataTransport: mode})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	placements, err := client.routing.ListPGs(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	pgID := func(placement routing.Placement) uint64 {
		targets := placement.Replicas()
		if placement.Immutable() || len(targets) != 3 {
			t.Fatalf("unexpected Mutable placement: %v", targets)
		}
		seen := make(map[int32]bool, 3)
		for _, target := range targets {
			if target.PoolID != pool || target.PGID != targets[0].PGID || target.OSDID < 1 || target.OSDID > 3 || seen[target.OSDID] {
				t.Fatalf("unexpected replica: %+v", target)
			}
			seen[target.OSDID] = true
		}
		return targets[0].PGID
	}
	keys := make(map[uint64]string, len(placements))
	var ordered []uint64
	for _, placement := range placements {
		pg := pgID(placement)
		if _, exists := keys[pg]; exists {
			t.Fatalf("duplicate PG %d", pg)
		}
		ordered = append(ordered, pg)
		keys[pg] = ""
	}
	for attempt, covered := 0, 0; covered < len(keys) && attempt < 64*len(keys); attempt++ {
		key := fmt.Sprintf("robustness/baseline-%06d", attempt)
		placement, err := client.routing.Place(ctx, pool, key)
		if err != nil {
			t.Fatal(err)
		}
		pg := pgID(placement)
		if previous, ok := keys[pg]; !ok {
			t.Fatalf("unexpected PG %d for %s", pg, key)
		} else if previous == "" {
			keys[pg] = key
			covered++
		}
	}
	sort.Slice(ordered, func(left, right int) bool { return ordered[left] < ordered[right] })
	var output strings.Builder
	for _, pg := range ordered {
		if keys[pg] == "" {
			t.Fatalf("no baseline key for PG %d", pg)
		}
		fmt.Fprintf(&output, "%d.%d\t%s\n", pool, pg, keys[pg])
	}
	if len(keys) == 0 || output.Len() == 0 {
		t.Fatal("no Mutable PGs covered")
	}
	if err := os.WriteFile(path, []byte(output.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}
