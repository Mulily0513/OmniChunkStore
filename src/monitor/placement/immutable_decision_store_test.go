package placement

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"reflect"
	"testing"
	"time"

	"github.com/coreos/etcd/embed"
	"monitor/metadata"
	msg "monitor/transport/protocol/generated"
)

func TestImmutableDecisionStoreSerializesConflictingReservations(t *testing.T) {
	config := embed.NewConfig()
	config.Dir = t.TempDir()
	loopback := url.URL{Scheme: "http", Host: "127.0.0.1:0"}
	config.LCUrls = []url.URL{loopback}
	config.ACUrls = []url.URL{loopback}
	config.LPUrls = []url.URL{loopback}
	config.APUrls = []url.URL{loopback}
	config.InitialCluster = config.Name + "=" + loopback.String()
	server, err := embed.StartEtcd(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	select {
	case <-server.Server.ReadyNotify():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	store, err := metadata.NewEtcdClient([]string{server.Clients[0].Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	type outcome struct {
		decision immutableDecision
		err      error
	}
	results := make(chan outcome, 2)
	start := make(chan struct{})
	for _, digest := range []byte{1, 2} {
		go func(digest byte) {
			<-start
			decision, err := updateImmutableDecision(ctx, store, 1, 0, "object", immutableDecision{
				Epoch: 5, Size: 1, Digest: [32]byte{digest},
			}, false, nil, nil)
			results <- outcome{decision, err}
		}(digest)
	}
	close(start)
	first, second := <-results, <-results
	if (first.err == nil) == (second.err == nil) {
		t.Fatalf("expected one winner, got %+v and %+v", first, second)
	}
	winner := first.decision
	if first.err != nil {
		winner = second.decision
	}
	if decision, found, err := getImmutableDecision(ctx, store, 1, 0, "object", 5); err != nil || !found || !reflect.DeepEqual(decision, winner) {
		t.Fatalf("expected reserved identity, got %+v, %t, %v", decision, found, err)
	}
	members := []int32{1, 2, 3}
	if _, err := updateImmutableDecision(ctx, store, 1, 0, "object", winner, true, members, members[:2]); err == nil {
		t.Fatal("partial receipts committed an object")
	}
	committed, err := updateImmutableDecision(ctx, store, 1, 0, "object", winner, true, members, members)
	if err != nil || committed.State != immutableCommitted || committed.Digest != winner.Digest {
		t.Fatalf("failed to commit winning identity: %+v, %v", committed, err)
	}
	if decision, found, err := getImmutableDecision(ctx, store, 1, 0, "object", 5); err != nil || !found || !reflect.DeepEqual(decision, committed) {
		t.Fatalf("expected committed identity, got %+v, %t, %v", decision, found, err)
	}
	retry, err := updateImmutableDecision(ctx, store, 1, 0, "object", winner, true, members, nil)
	if err != nil || !reflect.DeepEqual(retry, committed) {
		t.Fatalf("retry did not observe persisted decision: %+v, %v", retry, err)
	}
	if err := deleteImmutableDecision(ctx, store, 1, 0, "object", 4); err == nil {
		t.Fatal("old epoch deleted a committed object")
	}
	if err := deleteImmutableDecision(ctx, store, 1, 0, "object", 5); err != nil {
		t.Fatal(err)
	}
	if decision, found, err := getImmutableDecision(ctx, store, 1, 0, "object", 5); err != nil || !found || decision.State != immutableDeleted {
		t.Fatalf("expected durable tombstone, got %+v, %t, %v", decision, found, err)
	}
	for _, commit := range []bool{false, true} {
		if _, err := updateImmutableDecision(ctx, store, 1, 0, "object", winner, commit, members, members); err == nil {
			t.Fatalf("late update (commit=%t) bypassed the durable tombstone", commit)
		}
	}

	const poolID = 99
	AllPools.RwMutex.Lock()
	previous := AllPools.pools
	AllPools.pools = map[PoolID]*PoolConfig{poolID: {
		Mode:      msg.PoolMode_IMMUTABLE,
		PoolPgMap: PoolPGsConfig{PgMap: map[string]PGConfig{"0": {CoreIndex: 2, OsdList: []int{3, 5, 7}}}},
	}}
	AllPools.RwMutex.Unlock()
	t.Cleanup(func() {
		AllPools.RwMutex.Lock()
		AllPools.pools = previous
		AllPools.RwMutex.Unlock()
	})
	identity := immutableDecision{Epoch: 1, Digest: [32]byte{9}, Size: 1}
	if _, err := updateImmutableDecision(ctx, store, poolID, 0, "verified", identity, false, nil, nil); err != nil {
		t.Fatal(err)
	}
	verified := make([]int32, 0, 3)
	verify := func(_ context.Context, member int32, shard uint32, primary int32, reserved immutableDecision) error {
		if shard != 2 || primary != 3 || reserved.State != immutableReserved || reserved.Digest != identity.Digest {
			t.Fatalf("verification did not use authoritative placement and reservation: %d %d %+v", shard, primary, reserved)
		}
		verified = append(verified, member)
		return nil
	}
	if _, err := verifyAndCommitImmutable(ctx, store, poolID, 0, "verified", identity,
		func(context.Context, int32, uint32, int32, immutableDecision) error {
			return fmt.Errorf("replica unavailable")
		}); err == nil {
		t.Fatal("commit succeeded without verification")
	}
	result, err := verifyAndCommitImmutable(ctx, store, poolID, 0, "verified", identity, verify)
	if err != nil || result.State != immutableCommitted || len(verified) != 3 || verified[0] != 3 || verified[1] != 5 || verified[2] != 7 {
		t.Fatalf("commit did not verify every authoritative member: %+v %v %v", result, verified, err)
	}

	if _, err := updateImmutableDecision(ctx, store, poolID, 0, "deleted-during-verify", identity, false, nil, nil); err != nil {
		t.Fatal(err)
	}
	_, err = verifyAndCommitImmutable(ctx, store, poolID, 0, "deleted-during-verify", identity,
		func(ctx context.Context, member int32, _ uint32, _ int32, _ immutableDecision) error {
			if member == 7 {
				if err := deleteImmutableDecision(ctx, store, poolID, 0, "deleted-during-verify", identity.Epoch); err != nil {
					t.Fatal(err)
				}
			}
			return nil
		})
	if err == nil {
		t.Fatal("commit succeeded after deletion won during verification")
	}
	tombstone, found, err := getImmutableDecision(ctx, store, poolID, 0, "deleted-during-verify", identity.Epoch)
	if err != nil || !found || tombstone.State != immutableDeleted {
		t.Fatalf("late commit failed to preserve tombstone: %+v, %t, %v", tombstone, found, err)
	}

	const repairObject = "repair-deleted-during-verification"
	pending, err := (immutableDecision{Epoch: 1, State: immutableReserved}).commitWithMinimum(1, []int32{3, 5, 7}, []int32{3}, 1)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(pending)
	if err != nil {
		t.Fatal(err)
	}
	if stored, err := store.CompareAndPut(ctx, immutableDecisionKey(poolID, 0, repairObject), 0, string(encoded)); err != nil || !stored {
		t.Fatalf("seed pending repair: %t, %v", stored, err)
	}
	const decisionPrefix = "/immutable-decisions/99/0/"
	var scanned int
	for after := ""; ; {
		page, err := store.GetPrefixPage(ctx, decisionPrefix, after, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		if len(page) != 1 || page[0].Key <= after {
			t.Fatalf("repair scan did not advance: %+v after %q", page, after)
		}
		after = page[0].Key
		scanned++
	}
	if scanned != 3 {
		t.Fatalf("expected three decision records, scanned %d", scanned)
	}
	if err := completeImmutableRepair(ctx, store, poolID, 0, repairObject, pending, 5, func(context.Context) error {
		return fmt.Errorf("repair not durable")
	}); err == nil {
		t.Fatal("accepted unverified repair")
	}
	if err := completeImmutableRepair(ctx, store, poolID, 0, repairObject, pending, 5, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	remaining, found, err := getImmutableDecision(ctx, store, poolID, 0, repairObject, 1)
	if err != nil || !found || !reflect.DeepEqual(remaining.PendingRepair, []int32{7}) {
		t.Fatalf("unexpected remaining repairs: %+v, %t, %v", remaining, found, err)
	}
	if err := completeImmutableRepair(ctx, store, poolID, 0, repairObject, pending, 7, func(ctx context.Context) error {
		if err := deleteImmutableDecision(ctx, store, poolID, 0, repairObject, 1); err != nil {
			t.Fatal(err)
		}
		return nil
	}); err == nil {
		t.Fatal("late repair completion overwrote deletion")
	}
	deletedRepair, found, err := getImmutableDecision(ctx, store, poolID, 0, repairObject, 1)
	if err != nil || !found || deletedRepair.State != immutableDeleted || len(deletedRepair.PendingRepair) != 0 {
		t.Fatalf("repair tombstone not preserved: %+v, %t, %v", deletedRepair, found, err)
	}

	const changedObject = "placement-changed-during-verify"
	if _, err := updateImmutableDecision(ctx, store, poolID, 0, changedObject, identity, false, nil, nil); err != nil {
		t.Fatal(err)
	}
	_, err = verifyAndCommitImmutable(ctx, store, poolID, 0, changedObject, identity,
		func(_ context.Context, member int32, _ uint32, _ int32, _ immutableDecision) error {
			if member == 7 {
				AllPools.RwMutex.Lock()
				pgs := AllPools.pools[poolID].PoolPgMap.PgMap
				placement := pgs["0"]
				placement.OsdList = []int{3, 5, 8}
				pgs["0"] = placement
				AllPools.RwMutex.Unlock()
			}
			return nil
		})
	if err == nil {
		t.Fatal("commit succeeded using a stale replica set")
	}
	reservation, found, err := getImmutableDecision(ctx, store, poolID, 0, changedObject, identity.Epoch)
	if err != nil || !found || reservation.State != immutableReserved {
		t.Fatalf("expected unchanged reservation: %+v, %t, %v", reservation, found, err)
	}
}
