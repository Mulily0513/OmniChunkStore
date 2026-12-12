package placement

import (
	"context"
	"fmt"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/coreos/etcd/embed"
	"monitor/metadata"
	msg "monitor/transport/protocol/generated"
)

func deleteImmutableDecision(ctx context.Context, store *metadata.EtcdClient, pool, pg uint64, object string, epoch uint64) error {
	const replica = 1
	if _, err := beginImmutableDelete(ctx, store, pool, pg, object, epoch, []int32{replica}); err != nil {
		return err
	}
	_, err := acknowledgeImmutableDelete(ctx, store, pool, pg, object, epoch, replica)
	return err
}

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
	verified := make(chan int32, 3)
	verify := func(_ context.Context, member int32, shard uint32, primary int32, reserved immutableDecision) error {
		if shard != 2 || primary != 3 || reserved.State != immutableReserved || reserved.Digest != identity.Digest {
			return fmt.Errorf("verification did not use authoritative placement and reservation: %d %d %+v", shard, primary, reserved)
		}
		verified <- member
		return nil
	}
	if _, err := verifyAndCommitImmutable(ctx, store, poolID, 0, "verified", identity,
		func(context.Context, int32, uint32, int32, immutableDecision) error {
			return fmt.Errorf("replica unavailable")
		}); err == nil {
		t.Fatal("commit succeeded without verification")
	}
	if _, err := verifyAndCommitImmutable(ctx, store, poolID, 0, "verified", identity,
		func(_ context.Context, member int32, _ uint32, _ int32, _ immutableDecision) error {
			if member == 7 {
				return fmt.Errorf("replica %d unavailable", member)
			}
			return nil
		}); err == nil {
		t.Fatal("default full-copy policy committed with only two of three durable replicas")
	}
	reserved, found, err := getImmutableDecision(ctx, store, poolID, 0, "verified", identity.Epoch)
	if err != nil || !found || reserved.State != immutableReserved {
		t.Fatalf("failed full-copy admission changed the reservation: %+v, %t, %v", reserved, found, err)
	}
	result, err := verifyAndCommitImmutable(ctx, store, poolID, 0, "verified", identity, verify)
	close(verified)
	seen := make(map[int32]bool)
	for member := range verified {
		seen[member] = true
	}
	if err != nil || result.State != immutableCommitted || len(seen) != 3 || !seen[3] || !seen[5] || !seen[7] {
		t.Fatalf("commit did not verify every authoritative member: %+v %v %v", result, seen, err)
	}
	fullCopy, found, err := getImmutableDecision(ctx, store, poolID, 0, "verified", identity.Epoch)
	if err != nil || !found || !reflect.DeepEqual(fullCopy.PendingRepair, []int32{3, 5, 7}) || fullCopy.DurableReplicaHandoff {
		t.Fatalf("full-copy commit must persist pending publish without partial acknowledgement: %+v, %t, %v", fullCopy, found, err)
	}

	if _, err := updateImmutableDecision(ctx, store, poolID, 0, "deleted-during-verify", identity, false, nil, nil); err != nil {
		t.Fatal(err)
	}
	_, err = verifyAndCommitImmutable(ctx, store, poolID, 0, "deleted-during-verify", identity,
		func(ctx context.Context, member int32, _ uint32, _ int32, _ immutableDecision) error {
			if member == 7 {
				return deleteImmutableDecision(ctx, store, poolID, 0, "deleted-during-verify", identity.Epoch)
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

	const deletingObject = "commit-after-delete-intent"
	if _, err := updateImmutableDecision(ctx, store, poolID, 0, deletingObject, identity, false, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := beginImmutableDelete(ctx, store, poolID, 0, deletingObject, identity.Epoch, []int32{3, 5, 7}); err != nil {
		t.Fatal(err)
	}
	verifyCalls := make(chan struct{}, 3)
	_, err = verifyAndCommitImmutable(ctx, store, poolID, 0, deletingObject, identity,
		func(context.Context, int32, uint32, int32, immutableDecision) error {
			verifyCalls <- struct{}{}
			return nil
		})
	if err == nil || len(verifyCalls) != 0 {
		t.Fatalf("commit after delete intent: error=%v, verifier calls=%d", err, len(verifyCalls))
	}

	const repairObject = "repair-deleted-during-verification"
	repairIdentity := immutableDecision{Epoch: 1}
	if _, err := updateImmutableDecision(ctx, store, poolID, 0, repairObject, repairIdentity, false, nil, nil); err != nil {
		t.Fatal(err)
	}
	pool := AllPools.pools[poolID]
	pool.RwMutex.Lock()
	pool.ImmutableMinCopy = 1
	pool.RwMutex.Unlock()
	pending, err := verifyAndCommitImmutable(ctx, store, poolID, 0, repairObject, repairIdentity,
		func(_ context.Context, member int32, _ uint32, _ int32, _ immutableDecision) error {
			if member != 3 {
				return fmt.Errorf("replica %d unavailable", member)
			}
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	persisted, found, err := getImmutableDecision(ctx, store, poolID, 0, repairObject, repairIdentity.Epoch)
	if err != nil || !found || persisted.State != immutableCommitted || !reflect.DeepEqual(persisted.PendingRepair, []int32{3, 5, 7}) {
		t.Fatalf("commit did not atomically hand off publish and repair: %+v, %t, %v", persisted, found, err)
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
	if scanned != 4 {
		t.Fatalf("expected four decision records, scanned %d", scanned)
	}
	if err := completeImmutableRepair(ctx, store, poolID, 0, repairObject, pending, 5, func(context.Context) error {
		return fmt.Errorf("repair not durable")
	}); err == nil {
		t.Fatal("accepted unverified repair")
	}
	if err := completeImmutableRepair(ctx, store, poolID, 0, repairObject, pending, 3, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := completeImmutableRepair(ctx, store, poolID, 0, repairObject, pending, 5, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	remaining, found, err := getImmutableDecision(ctx, store, poolID, 0, repairObject, 1)
	if err != nil || !found || !reflect.DeepEqual(remaining.PendingRepair, []int32{7}) {
		t.Fatalf("unexpected remaining repairs: %+v, %t, %v", remaining, found, err)
	}
	key := immutableDecisionKey(poolID, 0, repairObject)
	_, auditRevision, err := store.GetVersioned(ctx, key)
	if err != nil || auditRevision == 0 {
		t.Fatalf("read repair audit revision: %d, %v", auditRevision, err)
	}
	audit := remaining
	audit.PendingRepair = []int32{3}
	if err := completeImmutableRepair(ctx, store, poolID, 0, repairObject, pending, 7, func(ctx context.Context) error {
		if _, err := beginImmutableDelete(ctx, store, poolID, 0, repairObject, 1, []int32{3, 5, 7}); err != nil {
			t.Fatal(err)
		}
		return nil
	}); err == nil {
		t.Fatal("late repair completion overwrote the pending delete")
	}
	if stored, err := persistImmutableRepairAudit(ctx, store, poolID, key, auditRevision, audit); err != nil || stored {
		t.Fatalf("stale repair audit CAS: stored=%t, err=%v", stored, err)
	}
	deletingRepair, found, err := getImmutableDecision(ctx, store, poolID, 0, repairObject, 1)
	if err != nil || !found || deletingRepair.State != immutableDeleting || len(deletingRepair.PendingRepair) != 0 ||
		!reflect.DeepEqual(deletingRepair.PendingDelete, []int32{3, 5, 7}) {
		t.Fatalf("repair changed pending delete: %+v, %t, %v", deletingRepair, found, err)
	}
	for _, member := range deletingRepair.PendingDelete {
		if _, err := acknowledgeImmutableDelete(ctx, store, poolID, 0, repairObject, 1, member); err != nil {
			t.Fatal(err)
		}
	}
	deletedRepair, found, err := getImmutableDecision(ctx, store, poolID, 0, repairObject, 1)
	if err != nil || !found || deletedRepair.State != immutableDeleted || len(deletedRepair.PendingRepair) != 0 {
		t.Fatalf("repair tombstone not preserved: %+v, %t, %v", deletedRepair, found, err)
	}

	t.Run("migration fence rejects a previously read revision", func(t *testing.T) {
		const object = "migration-fence-fixture"
		const fencedPool = poolID + 1
		decisionKey := immutableDecisionKey(fencedPool, 0, object)
		indexKey := immutableListKey(fencedPool, object)
		if stored, err := store.CompareAndPut(ctx, decisionKey, 0, "original"); err != nil || !stored {
			t.Fatalf("seed decision: stored=%t, err=%v", stored, err)
		}
		_, revision, err := store.GetVersioned(ctx, decisionKey)
		if err != nil || revision == 0 {
			t.Fatalf("read decision: revision=%d, err=%v", revision, err)
		}
		fence := immutableMigrationFence(fencedPool)
		if stored, err := store.CompareAndPut(ctx, fence, 0, "fenced"); err != nil || !stored {
			t.Fatalf("install fence: stored=%t, err=%v", stored, err)
		}
		if stored, err := store.CompareAndPut(ctx, decisionKey, revision, "late", fence); err == nil || stored {
			t.Fatalf("late decision CAS: stored=%t, err=%v", stored, err)
		}
		indexValue := "9"
		if stored, err := store.CompareAndPutIndexed(ctx, decisionKey, revision, "late", indexKey, &indexValue, fence); err == nil || stored {
			t.Fatalf("late indexed CAS: stored=%t, err=%v", stored, err)
		}
		if stored, err := store.CompareAndPutDerived(ctx, decisionKey, revision, indexKey, indexValue, fence); err == nil || stored {
			t.Fatalf("late index backfill: stored=%t, err=%v", stored, err)
		}
		if value, current, err := store.GetVersioned(ctx, decisionKey); err != nil || value != "original" || current != revision {
			t.Fatalf("fenced mutation changed decision: value=%q, revision=%d, err=%v", value, current, err)
		}
		if _, current, err := store.GetVersioned(ctx, indexKey); err != nil || current != 0 {
			t.Fatalf("fenced mutation created index: revision=%d, err=%v", current, err)
		}
	})
	t.Run("export fenced records across pages", func(t *testing.T) {
		const exportPool = poolID + 2
		const pg = 3
		members := []int32{3, 5, 7}
		inventories := map[int32]map[string]migrationReplicaRecord{
			3: {"published-without-row": {State: migrationPublished, Epoch: 1, Size: 7}},
			5: nil, 7: nil,
		}
		seen := make(map[string]byte)
		var exported immutableMigrationManifest
		collect := func(manifest immutableMigrationManifest) error {
			exported = manifest
			if manifest.Pool != exportPool || manifest.PG != pg || manifest.Epoch != 1 || manifest.FenceRevision == 0 {
				return fmt.Errorf("incorrect manifest identity")
			}
			for index, record := range manifest.Records {
				if len(record.Value) < 38 || index > 0 && manifest.Records[index-1].Object >= record.Object {
					return fmt.Errorf("unsorted, duplicate or short export record for %q", record.Object)
				}
				seen[record.Object] = record.Value[1]
			}
			return nil
		}
		if err := exportFencedImmutableDecisions(ctx, store, exportPool, pg, 1, members, inventories, 0, collect); err == nil {
			t.Fatal("export accepted an unfenced pool")
		}
		for index := 0; index < 130; index++ {
			name := fmt.Sprintf("object/%03d", index)
			value := `{"Epoch":1,"State":1}`
			if index == 129 {
				value = `{"Epoch":1,"State":3}`
			}
			if stored, err := store.CompareAndPut(ctx, immutableDecisionKey(exportPool, pg, name), 0, value); err != nil || !stored {
				t.Fatalf("seed %q: stored=%t, err=%v", name, stored, err)
			}
		}
		fence := immutableMigrationFence(exportPool)
		if stored, err := store.CompareAndPut(ctx, fence, 0, "fenced"); err != nil || !stored {
			t.Fatalf("install export fence: stored=%t, err=%v", stored, err)
		}
		_, revision, err := store.GetVersioned(ctx, fence)
		if err != nil || revision == 0 {
			t.Fatalf("read export fence: revision=%d, err=%v", revision, err)
		}
		if err := exportFencedImmutableDecisions(ctx, store, exportPool, pg+1, 0, members, inventories, revision, collect); err == nil {
			t.Fatal("empty export accepted a zero placement epoch")
		}
		if err := exportFencedImmutableDecisions(ctx, store, exportPool, pg+1, 1, []int32{3, 3}, inventories, revision, collect); err == nil {
			t.Fatal("empty export accepted duplicate placement members")
		}
		aliasKey := immutableDecisionKey(exportPool, pg+1, "") + "YR"
		if stored, err := store.CompareAndPut(ctx, aliasKey, 0, `{"Epoch":1,"State":1}`); err != nil || !stored {
			t.Fatalf("seed aliased key: stored=%t, err=%v", stored, err)
		}
		if err := exportFencedImmutableDecisions(ctx, store, exportPool, pg+1, 1, members, inventories, revision, collect); err == nil || !strings.Contains(err.Error(), "object key") {
			t.Fatalf("export accepted noncanonical object key: %v", err)
		}
		if err := exportFencedImmutableDecisions(ctx, store, exportPool, pg, 1, members, nil, revision, collect); err == nil || len(seen) != 0 {
			t.Fatalf("export accepted incomplete inventories: %v", err)
		}
		if err := exportFencedImmutableDecisions(ctx, store, exportPool, pg, 1, members, inventories, revision, collect); err != nil || len(seen) != 131 || seen["object/129"] != 4 || seen["published-without-row"] != 2 {
			t.Fatalf("export: count=%d, tombstone=%d, err=%v", len(seen), seen["object/129"], err)
		}
		checkAuthorization := func(manifest immutableMigrationManifest) (bool, error) {
			return checkImmutableMigrationAuthorization(ctx, store, manifest.Pool, manifest.PG, manifest.Epoch,
				manifest.FenceRevision, manifest.Digest)
		}
		if authorized, err := checkAuthorization(exported); err != nil || authorized {
			t.Fatalf("before authorization: authorized=%t, err=%v", authorized, err)
		}
		seals := map[int32][32]byte{3: exported.Digest, 5: exported.Digest}
		if err := persistImmutableMigrationAuthorization(ctx, store, exported, seals); err == nil {
			t.Fatal("authorized migration with a missing seal")
		}
		seals[7] = [32]byte{1}
		if err := persistImmutableMigrationAuthorization(ctx, store, exported, seals); err == nil {
			t.Fatal("authorized migration with a conflicting seal")
		}
		seals[7] = exported.Digest
		for attempt := 0; attempt < 2; attempt++ {
			if err := persistImmutableMigrationAuthorization(ctx, store, exported, seals); err != nil {
				t.Fatalf("authorize attempt %d: %v", attempt, err)
			}
		}
		if authorized, err := checkAuthorization(exported); err != nil || !authorized {
			t.Fatalf("after authorization: authorized=%t, err=%v", authorized, err)
		}
		conflicting := exported
		conflicting.Records = nil
		conflicting.Digest = conflicting.contentDigest()
		wrongPG := exported
		wrongPG.PG++
		wrongPG.Digest = wrongPG.contentDigest()
		wrongEpoch := exported
		wrongEpoch.Epoch++
		wrongEpoch.Digest = wrongEpoch.contentDigest()
		for label, candidate := range map[string]immutableMigrationManifest{
			"different manifest": conflicting, "different PG": wrongPG, "different epoch": wrongEpoch,
		} {
			if authorized, err := checkAuthorization(candidate); err != nil || authorized {
				t.Fatalf("%s: authorized=%t, err=%v", label, authorized, err)
			}
		}
		otherSeals := map[int32][32]byte{3: conflicting.Digest, 5: conflicting.Digest, 7: conflicting.Digest}
		if err := persistImmutableMigrationAuthorization(ctx, store, conflicting, otherSeals); err == nil {
			t.Fatal("overwrote the migration authorization")
		}
		if stored, err := store.CompareAndPut(ctx, fence, revision, "replaced"); err != nil || !stored {
			t.Fatalf("replace export fence: stored=%t, err=%v", stored, err)
		}
		if authorized, err := checkAuthorization(exported); err != nil || authorized {
			t.Fatalf("after fence replacement: authorized=%t, err=%v", authorized, err)
		}
		if err := persistImmutableMigrationAuthorization(ctx, store, exported, seals); err == nil {
			t.Fatal("authorized migration after the original fence was replaced")
		}
		err = exportFencedImmutableDecisions(ctx, store, exportPool, pg, 1, members, inventories, revision, func(immutableMigrationManifest) error {
			t.Fatal("delivered a manifest for a replaced fence")
			return nil
		})
		if err == nil || !strings.Contains(err.Error(), "original migration fence") {
			t.Fatalf("export accepted replaced fence: %v", err)
		}
	})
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

	t.Run("ordered list index follows decision CAS", func(t *testing.T) {
		const prefix = "indexed/"
		objects := []string{prefix + "a", prefix + "a\x00", prefix + "z", prefix + "\xff"}
		members := []int32{3, 5, 7}
		identity := immutableDecision{Epoch: 1, Size: 42}
		for index := len(objects) - 1; index >= 0; index-- {
			object := objects[index]
			if _, err := updateImmutableDecision(ctx, store, poolID, 0, object, identity, false, nil, nil); err != nil {
				t.Fatal(err)
			}
			key := immutableListKey(poolID, object)
			if _, revision, err := store.GetVersioned(ctx, key); err != nil || revision != 0 {
				t.Fatalf("reservation appeared in index: revision=%d error=%v", revision, err)
			}
			if _, err := updateImmutableDecision(ctx, store, poolID, 0, object, identity, true, members, members); err != nil {
				t.Fatal(err)
			}
			_, decisionRevision, err := store.GetVersioned(ctx, immutableDecisionKey(poolID, 0, object))
			if err != nil || decisionRevision == 0 {
				t.Fatalf("get committed decision: revision=%d error=%v", decisionRevision, err)
			}
			if size, indexRevision, err := store.GetVersioned(ctx, key); err != nil || size != "42" || indexRevision != decisionRevision {
				t.Fatalf("commit index is not atomic: size=%q index revision=%d decision revision=%d error=%v", size, indexRevision, decisionRevision, err)
			}
		}
		if _, err := beginImmutableDelete(ctx, store, poolID, 0, objects[2], identity.Epoch, members); err != nil {
			t.Fatal(err)
		}
		if _, err := updateImmutableDecision(ctx, store, poolID, 0, objects[2], identity, true, members, members); err == nil {
			t.Fatal("late commit recreated a deleting index entry")
		}
		for _, member := range members {
			if size, revision, err := store.GetVersioned(ctx, immutableListKey(poolID, objects[2])); err != nil || revision == 0 || size != "42" {
				t.Fatalf("index disappeared before all fences: size=%q revision=%d error=%v", size, revision, err)
			}
			if _, err := acknowledgeImmutableDelete(ctx, store, poolID, 0, objects[2], identity.Epoch, member); err != nil {
				t.Fatal(err)
			}
		}
		if _, revision, err := store.GetVersioned(ctx, immutableListKey(poolID, objects[2])); err != nil || revision != 0 {
			t.Fatalf("index survived all fences: revision=%d error=%v", revision, err)
		}
		key := immutableListKey(poolID, objects[0])
		if err := store.Delete(ctx, key); err != nil {
			t.Fatal(err)
		}
		if err := backfillImmutableDecisions(ctx, store, poolID); err != nil {
			t.Fatal(err)
		}
		if size, revision, err := store.GetVersioned(ctx, key); err != nil || revision == 0 || size != "42" {
			t.Fatalf("committed index was not backfilled: size=%q revision=%d error=%v", size, revision, err)
		}
		if err := backfillPublishedImmutable(ctx, store, poolID, 0, ImmutableListEntry{Name: strings.Repeat("x", 65536), Size: 7}); err == nil {
			t.Fatal("backfill accepted a name that cannot be used as a list marker")
		}
		for _, entry := range []ImmutableListEntry{{Name: objects[2], Size: 42}, {Name: "legacy-only", Size: 7}} {
			if err := backfillPublishedImmutable(ctx, store, poolID, 0, entry); err != nil {
				t.Fatal(err)
			}
		}
		if size, revision, err := store.GetVersioned(ctx, immutableListKey(poolID, "legacy-only")); err != nil || revision == 0 || size != "7" {
			t.Fatalf("legacy published object not indexed: size=%q revision=%d error=%v", size, revision, err)
		}
		if _, _, err := ListImmutablePage(ctx, store, poolID, prefix, "", 1); err == nil {
			t.Fatal("unbackfilled list returned a page")
		}
		if err := store.Put(ctx, immutableListReadyKey(poolID), "1"); err != nil {
			t.Fatal(err)
		}
		entries, next, err := ListImmutablePage(ctx, store, poolID, prefix, "a", 2)
		if err != nil || len(entries) != 2 || entries[0].Name != objects[0] || entries[1].Name != objects[1] || next != objects[1] {
			t.Fatalf("unexpected indexed page: %+v, %q, %v", entries, next, err)
		}
		entries, next, err = ListImmutablePage(ctx, store, poolID, prefix, next, 2)
		if err != nil || len(entries) != 1 || entries[0].Name != objects[3] || entries[0].Size != 42 || next != "" {
			t.Fatalf("unexpected final indexed page: %+v, %q, %v", entries, next, err)
		}
		if entries, next, err := ListImmutablePage(ctx, store, poolID, prefix, "z", 2); err != nil || len(entries) != 0 || next != "" {
			t.Fatalf("marker after prefix returned data: %+v, %q, %v", entries, next, err)
		}
		longNames := make([]string, 40)
		for idx := range longNames {
			longNames[idx] = fmt.Sprintf("large/%03d/%s", idx, strings.Repeat("x", 60000))
			if err := store.Put(ctx, immutableListKey(poolID, longNames[idx]), "42"); err != nil {
				t.Fatal(err)
			}
		}
		var listed []string
		largeMarker := ""
		for pageNumber := 0; pageNumber < 2; pageNumber++ {
			page, next, err := ListImmutablePage(ctx, store, poolID, "large/", largeMarker, maxImmutableListPage)
			if err != nil || len(page) == 0 {
				t.Fatalf("long-name page %d: entries=%d error=%v", pageNumber, len(page), err)
			}
			if pageNumber == 0 && (next != page[len(page)-1].Name || len(page) >= len(longNames)) {
				t.Fatal("byte-limited page did not return an exclusive continuation marker")
			}
			if pageNumber == 1 && next != "" {
				t.Fatal("final long-name page unexpectedly has a continuation marker")
			}
			for _, entry := range page {
				listed = append(listed, entry.Name)
			}
			largeMarker = next
		}
		if !reflect.DeepEqual(listed, longNames) {
			t.Fatalf("long-name pagination changed ordering or membership: got %d names, want %d", len(listed), len(longNames))
		}
		marker := ""
		for _, object := range []string{objects[0], objects[1], objects[3]} {
			page, err := store.GetPrefixPage(ctx, immutableListKey(poolID, prefix), marker, 1)
			if err != nil || len(page) != 1 || page[0].Key != immutableListKey(poolID, object) {
				t.Fatalf("page after %q: %+v, %v; want %q", marker, page, err, object)
			}
			marker = page[0].Key
		}
		if page, err := store.GetPrefixPage(ctx, immutableListKey(poolID, prefix), marker, 1); err != nil || len(page) != 0 {
			t.Fatalf("expected end of list after %q: %+v, %v", marker, page, err)
		}
	})
}
