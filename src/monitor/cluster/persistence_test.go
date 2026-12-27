// SPDX-License-Identifier: MulanPSL-2.0
package cluster

import (
	"bytes"
	"context"
	"errors"
	"monitor/config/settings"
	"monitor/metadata"
	msg "monitor/transport/protocol/generated"
	"net/url"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/coreos/etcd/embed"
	"github.com/google/uuid"
)

func TestRestoredDownOSDKeepsMembershipGraceWithoutAHeartbeat(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LCUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.LPUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	server, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	select {
	case <-server.Server.ReadyNotify():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	client, err := metadata.NewEtcdClient([]string{server.Clients[0].Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	state := New(client, nil)
	if err := state.publishOSDs(ctx, map[OSDID]*OSDInfo{1: {Osdid: 1, IsIn: true}}, true); err != nil {
		t.Fatal(err)
	}
	reloaded := New(client, nil)
	before := time.Now()
	if err := reloaded.LoadOSDMapFromEtcd(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if node := reloaded.osds.Osdinfo[1]; node == nil || !node.IsIn || node.IsUp {
		t.Fatalf("restore changed persisted OSD state: %+v", node)
	}
	last := reloaded.heartbeats[1].lastHeartBeat
	if last.Add(heartbeatInterval).After(now) {
		t.Fatalf("restored down OSD looks like it sent a heartbeat: %v", last)
	}
	outAt := last.Add(osdDownInterval + osdDownOutInterval)
	if outAt.Before(before.Add(osdDownOutInterval)) || outAt.After(now.Add(osdDownOutInterval)) {
		t.Fatalf("restored down OSD should get exactly one auto-out grace window, got %v", outAt)
	}
}

func TestRejectedMutationsKeepPublishedState(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LCUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.LPUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	server, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	select {
	case <-server.Server.ReadyNotify():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	client, err := metadata.NewEtcdClient([]string{server.Clients[0].Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	lease, err := client.Grant(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	revision, err := client.AcquireLeaseKey(ctx, "/test/leader", "leader", lease)
	if err != nil || revision == 0 {
		t.Fatalf("acquire leader: revision %d, error %v", revision, err)
	}
	fenced := client.WithFence("/test/leader", revision)
	state := New(fenced, nil)
	registeredID := uuid.New()
	for _, endpoint := range []string{"osd-one:4777", "osd-one:4777", "osd-one:4888"} {
		if err := state.RegisterOSDManagement(ctx, registeredID, endpoint); err != nil {
			t.Fatal(err)
		}
	}
	if err := state.RegisterOSDManagement(ctx, uuid.New(), "osd-one:4888"); !errors.Is(err, ErrManagementEndpointInUse) {
		t.Fatalf("duplicate management endpoint: %v", err)
	}
	if value, err := client.Get(ctx, managementEndpointPrefix+registeredID.String()); err != nil || value != "osd-one:4888" {
		t.Fatalf("durable management registration = %q, %v", value, err)
	}

	initial := &PoolConfig{Poolid: 1, Name: "pool", PGSize: 1, PGCount: 2,
		PoolPgMap: PoolPGsConfig{Version: 1, PgMap: map[string]PGConfig{
			"0": {Version: 1, PgState: PgCreating, OsdList: []int{1}},
			"1": {Version: 1, PgState: PgCreating, OsdList: []int{1}},
		}},
	}
	if err := state.commitPool(ctx, initial); err != nil {
		t.Fatal(err)
	}
	if err := state.publishOSDs(ctx, map[OSDID]*OSDInfo{1: {Osdid: 1, IsIn: true, IsUp: true}}, true); err != nil {
		t.Fatal(err)
	}
	const retries = 12
	var writers sync.WaitGroup
	for i := 0; i < retries; i++ {
		writers.Add(1)
		go func() {
			defer writers.Done()
			id, code := state.ProcessApplyIDMessage(ctx, "repeated-registration")
			if id != 2 || code != msg.ApplyIDErrorCode_ApplyIdOk {
				t.Errorf("registration returned ID %d with %v", id, code)
			}
		}()
	}
	writers.Wait()
	reloaded := New(client, nil)
	if err := reloaded.LoadOSDMapFromEtcd(ctx); err != nil {
		t.Fatal(err)
	}
	if len(reloaded.osds.Osdinfo) != 2 || reloaded.osds.Osdinfo[2].Uuid != "repeated-registration" {
		t.Fatal("concurrent retries failed to preserve a single durable registration")
	}
	observation := &msg.OSDObservedPG{PoolId: 1, PgId: 0, LeaderId: 1, Term: 5, ShardId: 1, Members: []int32{1}}
	if err := state.ObservePGLeader(ctx, 1, observation); err != nil {
		t.Fatal(err)
	}
	if got := state.pools.pools[1].PoolPgMap.PgMap["0"].PgState; got != PgCreating {
		t.Fatalf("leader from the wrong shard activated PG: %v", got)
	}
	observation.ShardId = 0
	if err := state.ObservePGLeader(ctx, 1, observation); err != nil {
		t.Fatal(err)
	}
	if err := reloaded.LoadPoolConfig(ctx); err != nil {
		t.Fatal(err)
	}
	durable := reloaded.pools.pools[1].PoolPgMap
	if durable.Version != 2 || durable.PgMap["0"].PgState != PgActive || durable.PgMap["0"].ObservedLeaderTerm != 5 {
		t.Fatalf("leader report was not durable: %+v", durable)
	}
	remap := clonePool(state.pools.pools[1])
	pg := remap.PoolPgMap.PgMap["0"]
	pg.SetPgState(PgRemapped)
	pg.NewOsdList = []int{1}
	pg.NewCoreIndex = 1
	remap.PoolPgMap.PgMap["0"] = pg
	if err := state.commitPool(ctx, remap); err != nil {
		t.Fatal(err)
	}
	proof := &msg.OSDObservedPG{PoolId: 1, PgId: 0, ShardId: 0,
		CommittedMembershipIndex: 7, CommittedMembers: []int32{2}}
	if err := state.ObservePGMembership(ctx, 1, proof); err != nil {
		t.Fatal(err)
	}
	if got := state.pools.pools[1].PoolPgMap.PgMap["0"].ConfirmedMembershipIndex; got != 0 {
		t.Fatalf("unexpected member set was confirmed at %d", got)
	}
	proof.CommittedMembers = []int32{1}
	if err := state.ObservePGMembership(ctx, 1, proof); err != nil {
		t.Fatal(err)
	}
	if err := reloaded.LoadPoolConfig(ctx); err != nil {
		t.Fatal(err)
	}
	if got := reloaded.pools.pools[1].PoolPgMap.PgMap["0"].ConfirmedMembershipIndex; got != 7 {
		t.Fatalf("confirmation was not persisted: %d", got)
	}
	afterChange := reloaded.pools.pools[1].PoolPgMap
	updated := afterChange.PgMap["0"]
	if afterChange.Version != 3 || updated.PgState != PgActive || updated.CoreIndex != 1 || len(updated.NewOsdList) != 0 {
		t.Fatalf("membership completion was not durable: %+v", afterChange)
	}
	observation.ShardId = 1
	observation.Term = 8
	if err := state.ObservePGLeader(ctx, 1, observation); err != nil {
		t.Fatal(err)
	}
	observation.Term = 7
	if err := state.ObservePGLeader(ctx, 1, observation); err != nil {
		t.Fatal(err)
	}
	route := state.pools.pools[1].PoolPgMap
	if got := route.PgMap["0"]; route.Version != 4 || got.Version != updated.Version ||
		got.ObservedLeaderID != 1 || got.ObservedLeaderTerm != 8 || got.PgState != PgActive {
		t.Fatalf("leader refresh changed PG placement or accepted stale term: %+v", route)
	}
	if err := client.Revoke(ctx, lease); err != nil {
		t.Fatal(err)
	}
	if err := state.RegisterOSDManagement(ctx, registeredID, "osd-one:4999"); !errors.Is(err, metadata.ErrFenceLost) {
		t.Fatalf("stale Monitor changed the management binding: %v", err)
	}

	if state.ProcessOsdOutMessage(ctx, 1) || !state.osds.Osdinfo[1].IsIn || state.osds.Version != 1 {
		t.Fatal("rejected OSD update changed the published map")
	}
	if err := state.ObservePGLeader(ctx, 1, &msg.OSDObservedPG{PoolId: 1, PgId: 1, LeaderId: 1, Term: 1, Members: []int32{1}}); !errors.Is(err, metadata.ErrFenceLost) {
		t.Fatalf("leader report: expected stale fence error, got %v", err)
	}
	if got := state.pools.pools[1]; got.PoolPgMap.Version != 4 || got.PoolPgMap.PgMap["1"].PgState&PgCreating == 0 {
		t.Fatal("rejected PG update changed the published map")
	}
	if err := state.ProcessDeletePoolMessage(ctx, "pool"); err == nil || state.pools.pools[1] == nil {
		t.Fatal("rejected delete removed the published pool")
	}
}

func TestImmutableTransitionResumesWithDurableSealEvidence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LCUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.LPUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	server, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	select {
	case <-server.Server.ReadyNotify():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	client, err := metadata.NewEtcdClient([]string{server.Clients[0].Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	lease, err := client.Grant(ctx, 15)
	if err != nil {
		t.Fatal(err)
	}
	revision, err := client.AcquireLeaseKey(ctx, "/test/transition-leader", "leader", lease)
	if err != nil || revision == 0 {
		t.Fatalf("acquire leader: revision %d, error %v", revision, err)
	}
	fenced := client.WithFence("/test/transition-leader", revision)
	state := New(fenced, nil)
	sources := []int{3, 1, 2}
	initial := &PoolConfig{Poolid: 2, Name: "immutable", PGSize: 3, PGCount: 1, FailureDomain: "host", Root: "defaultroot", Mode: msg.PoolMode_IMMUTABLE,
		PoolPgMap: PoolPGsConfig{Version: 1, PgMap: map[string]PGConfig{"0": {Version: 1, PgState: PgActive, OsdList: sources}}},
	}
	if err := state.commitPool(ctx, initial); err != nil {
		t.Fatal(err)
	}
	for id, host := range map[int]string{1: "one", 2: "two", 3: "three", 4: "four", 5: "one"} {
		state.osds.Osdinfo[OSDID(id)] = &OSDInfo{Osdid: id, Host: host, IsIn: true, IsUp: true, CoreNum: 1, Size: 1024}
	}
	if err := state.stageImmutableTransition(ctx, 2, 0, 1, []int{5, 1, 2}); !errors.Is(err, EFailureDomainNeedNotSatisfied) {
		t.Fatalf("same failure domain accepted: %v", err)
	}
	state.osds.Osdinfo[3].IsUp = false
	if err := state.stageImmutableTransition(ctx, 2, 0, 1, []int{4, 1, 2}); err == nil {
		t.Fatal("offline source accepted for planned seal")
	}
	state.osds.Osdinfo[3].IsUp = true
	targets := []int{4, 1, 2}
	if err := state.stageImmutableTransition(ctx, 2, 0, 1, targets); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int32{3, 4} {
		desired, err := state.DesiredOSDState(ctx, settings.New(fenced), id)
		if err != nil {
			t.Fatal(err)
		}
		info := desired.GetPgMap().GetPgs()[2].GetPi()[0]
		if info.GetSealSource() != (id == 3) || info.GetMigrationWork() != nil {
			t.Fatalf("unexpected seal direction or premature permit for OSD %d", id)
		}
	}
	public, err := state.ProcessGetPgMapMessage(ctx, nil, false)
	if err != nil || public.GetPgs()[2].GetPi()[0].GetSealSource() {
		t.Fatalf("management command leaked into the public PG map: %v, %v", public, err)
	}
	targets[0] = 5
	if err := state.stageImmutableTransition(ctx, 2, 0, 1, targets); err == nil {
		t.Fatal("transition target could be changed after scheduling")
	}
	if err := state.observeImmutableSeal(ctx, 2, 0, 4, 0, 1, sources); err == nil {
		t.Fatal("target acknowledged on behalf of a source")
	}
	if err := state.observeImmutableSeal(ctx, 2, 0, 3, 0, 2, sources); err == nil {
		t.Fatal("wrong source epoch counted as seal evidence")
	}
	if err := state.observeImmutableSeal(ctx, 2, 0, 3, 0, 1, []int{1, 2, 3}); err == nil {
		t.Fatal("wrong ordered layout counted as seal evidence")
	}
	proof := &msg.OSDObservedPG{PoolId: 2, Mode: msg.PoolMode_IMMUTABLE, State: msg.OSDObservedPGState_OSD_PG_FROZEN,
		Members: []int32{3, 1, 2}}
	targetProof := &msg.OSDObservedPG{PoolId: 2, Mode: msg.PoolMode_IMMUTABLE, State: msg.OSDObservedPGState_OSD_PG_RECOVERED,
		ImmutableTargetCompletion: &msg.ImmutableTargetCompletion{Epoch: 2, Members: []int32{4, 1, 2}}}
	if err := state.ObserveImmutableTargetCompletion(ctx, 4, targetProof); err == nil {
		t.Fatal("recorded target completion before migration authorization")
	}
	if err := state.ObserveImmutableSeal(ctx, 3, proof); err != nil || len(state.pools.pools[2].PoolPgMap.PgMap["0"].ImmutableTransition.SealedSources) != 0 {
		t.Fatalf("generic freeze counted as durable seal: %v", err)
	}
	proof.SealedPlacementEpoch = 1
	proof.State = msg.OSDObservedPGState_OSD_PG_ACTIVE
	if err := state.ObserveImmutableSeal(ctx, 3, proof); err == nil {
		t.Fatal("active PG reported a durable seal")
	}
	proof.State = msg.OSDObservedPGState_OSD_PG_FROZEN
	proof.RetiredPlacementEpoch = 1
	if err := state.ObserveImmutableSourceRetirement(ctx, 3, proof); err == nil {
		t.Fatal("recorded retirement before target completions")
	}
	if err := state.ObserveImmutableSeal(ctx, 3, proof); err != nil {
		t.Fatal(err)
	}
	if err := client.Revoke(ctx, lease); err != nil {
		t.Fatal(err)
	}
	if err := state.observeImmutableSeal(ctx, 2, 0, 1, 0, 1, sources); !errors.Is(err, metadata.ErrFenceLost) {
		t.Fatalf("stale leader persisted proof: %v", err)
	}
	if !sameOrderedMembers(state.pools.pools[2].PoolPgMap.PgMap["0"].ImmutableTransition.SealedSources, []int{3}) {
		t.Fatal("failed metadata write mutated published progress")
	}
	if len(state.pools.pools[2].PoolPgMap.PgMap["0"].ImmutableTransition.Permit) != 0 {
		t.Fatal("partial or rejected seals made a permit durable")
	}
	newLease, err := client.Grant(ctx, 15)
	if err != nil {
		t.Fatal(err)
	}
	newRevision, err := client.AcquireLeaseKey(ctx, "/test/transition-leader", "new leader", newLease)
	if err != nil || newRevision <= revision {
		t.Fatalf("acquire successor leader: revision %d, error %v", newRevision, err)
	}
	restarted := New(client.WithFence("/test/transition-leader", newRevision), nil)
	if err := restarted.LoadPoolConfig(ctx); err != nil {
		t.Fatal(err)
	}
	if !sameOrderedMembers(restarted.pools.pools[2].PoolPgMap.PgMap["0"].ImmutableTransition.SealedSources, []int{3}) {
		t.Fatal("successor leader did not recover the exact acknowledged progress")
	}
	if err := restarted.stageImmutableTransition(ctx, 2, 0, 1, []int{4, 1, 2}); err != nil {
		t.Fatalf("retrying exact transition after reload: %v", err)
	}
	for _, source := range []int{3, 1, 1, 2} {
		if err := restarted.observeImmutableSeal(ctx, 2, 0, source, 0, 1, sources); err != nil {
			t.Fatal(err)
		}
	}
	final := New(client, nil)
	if err := final.LoadPoolConfig(ctx); err != nil {
		t.Fatal(err)
	}
	for id, osd := range state.osds.Osdinfo {
		final.osds.Osdinfo[id] = osd
	}
	pool := final.pools.pools[2]
	pg := pool.PoolPgMap.PgMap["0"]
	transition := pg.ImmutableTransition
	if transition == nil || !sameOrderedMembers(transition.SealedSources, []int{1, 2, 3}) ||
		!sameOrderedMembers(transition.Targets, []int{4, 1, 2}) || !sameOrderedMembers(pg.OsdList, sources) ||
		len(transition.Permit) != migrationPermitSize || pool.PoolPgMap.Version != 3 ||
		publishedPlacementEpoch(pool.Mode, pg.PlacementEpoch) != 1 {
		t.Fatal("all source seals did not publish exactly one durable migration permit without changing active placement")
	}
	for _, id := range []int32{1, 3, 4, 5} {
		desired, err := final.DesiredOSDState(ctx, settings.New(client), id)
		if err != nil {
			t.Fatal(err)
		}
		info := desired.GetPgMap().GetPgs()[2].GetPi()[0]
		work := info.GetMigrationWork()
		if id == 5 {
			if work != nil {
				t.Fatal("unrelated OSD received a migration permit")
			}
			continue
		}
		if !bytes.Equal(work.GetPermit(), transition.Permit) || work.GetTargetEpoch() != 2 || work.GetRetireSource() ||
			!reflect.DeepEqual(work.GetTargetMembers(), []int32{4, 1, 2}) || info.GetSealSource() != (id != 4) {
			t.Fatalf("incorrect migration work after restart for OSD %d", id)
		}
	}
	public, err = final.ProcessGetPgMapMessage(ctx, nil, false)
	if err != nil || public.GetPgs()[2].GetPi()[0].GetMigrationWork() != nil {
		t.Fatal("migration permit leaked into the public PG map")
	}
	for _, edit := range []func(*PGConfig){
		func(next *PGConfig) { next.ImmutableTransition = nil },
		func(next *PGConfig) { next.ImmutableTransition = &immutableTransition{Targets: transition.Targets} },
		func(next *PGConfig) {
			changed := *transition
			changed.Permit = append([]byte(nil), transition.Permit...)
			changed.Permit[0] ^= 1
			next.ImmutableTransition = &changed
		},
		func(next *PGConfig) { next.OsdList = transition.Targets; next.PlacementEpoch = 2 },
	} {
		next := clonePool(pool)
		edit(&pg)
		next.PoolPgMap.PgMap["0"] = pg
		if err := restarted.commitPool(ctx, next); err == nil {
			t.Fatal("unfenced transition change published")
		}
		pg = pool.PoolPgMap.PgMap["0"]
	}
	if err := restarted.ObserveImmutableTargetCompletion(ctx, 3, targetProof); err == nil {
		t.Fatal("recorded completion from a source-only OSD")
	}
	targetProof.ImmutableTargetCompletion.Members = []int32{1, 2, 4}
	if err := restarted.ObserveImmutableTargetCompletion(ctx, 4, targetProof); err == nil {
		t.Fatal("recorded completion for the wrong ordered target placement")
	}
	targetProof.ImmutableTargetCompletion.Members = []int32{4, 1, 2}
	targetProof.ImmutableTargetCompletion.Epoch = 3
	if err := restarted.ObserveImmutableTargetCompletion(ctx, 4, targetProof); err == nil {
		t.Fatal("recorded completion for the wrong target epoch")
	}
	targetProof.ImmutableTargetCompletion.Epoch = 2
	targetProof.ShardId = 1
	if err := restarted.ObserveImmutableTargetCompletion(ctx, 4, targetProof); err == nil {
		t.Fatal("recorded completion from the wrong shard")
	}
	targetProof.ShardId = 0
	for _, reporter := range []int32{4, 1, 4} {
		if err := restarted.ObserveImmutableTargetCompletion(ctx, reporter, targetProof); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Revoke(ctx, newLease); err != nil {
		t.Fatal(err)
	}
	if err := restarted.ObserveImmutableTargetCompletion(ctx, 2, targetProof); !errors.Is(err, metadata.ErrFenceLost) {
		t.Fatalf("stale leader recorded completion: %v", err)
	}
	completionLease, err := client.Grant(ctx, 15)
	if err != nil {
		t.Fatal(err)
	}
	completionRevision, err := client.AcquireLeaseKey(ctx, "/test/transition-leader", "completion leader", completionLease)
	if err != nil || completionRevision <= newRevision {
		t.Fatalf("acquire completion leader: revision %d, error %v", completionRevision, err)
	}
	completionLeader := New(client.WithFence("/test/transition-leader", completionRevision), nil)
	if err := completionLeader.LoadPoolConfig(ctx); err != nil {
		t.Fatal(err)
	}
	pool = completionLeader.pools.pools[2]
	pg = pool.PoolPgMap.PgMap["0"]
	if !sameOrderedMembers(pg.ImmutableTransition.ReadyTargets, []int{1, 4}) ||
		!sameOrderedMembers(pg.OsdList, sources) || pool.PoolPgMap.Version != 3 ||
		publishedPlacementEpoch(pool.Mode, pg.PlacementEpoch) != 1 {
		t.Fatal("completion evidence did not survive restart independently of active placement")
	}
	if err := completionLeader.ObserveImmutableTargetCompletion(ctx, 2, targetProof); err != nil {
		t.Fatal(err)
	}
	pool = completionLeader.pools.pools[2]
	pg = pool.PoolPgMap.PgMap["0"]
	if !sameOrderedMembers(pg.ImmutableTransition.ReadyTargets, []int{1, 2, 4}) ||
		!sameOrderedMembers(pg.OsdList, sources) || pool.PoolPgMap.Version != 4 ||
		publishedPlacementEpoch(pool.Mode, pg.PlacementEpoch) != 1 {
		t.Fatal("all target completions bypassed the source retirement barrier")
	}
	for id, osd := range state.osds.Osdinfo {
		completionLeader.osds.Osdinfo[id] = osd
	}
	for _, id := range []int32{1, 3, 4, 5} {
		desired, err := completionLeader.DesiredOSDState(ctx, settings.New(client), id)
		if err != nil {
			t.Fatal(err)
		}
		work := desired.GetPgMap().GetPgs()[2].GetPi()[0].GetMigrationWork()
		if work.GetRetireSource() != (id == 1 || id == 3) || work.GetActivateTarget() {
			t.Fatalf("unexpected retirement instruction for OSD %d", id)
		}
	}
	targetProof.ImmutableTargetCompletion.Activated = true
	if err := completionLeader.ObserveImmutableTargetCompletion(ctx, 4, targetProof); err == nil {
		t.Fatal("accepted activation before all sources retired")
	}
	if err := completionLeader.ObserveImmutableSourceRetirement(ctx, 4, proof); err == nil {
		t.Fatal("accepted retirement from target-only OSD")
	}
	proof.Members = []int32{1, 2, 3}
	if err := completionLeader.ObserveImmutableSourceRetirement(ctx, 3, proof); err == nil {
		t.Fatal("accepted retirement for reordered source membership")
	}
	proof.Members = []int32{3, 1, 2}
	for _, reporter := range []int32{3, 1, 3, 2} {
		if err := completionLeader.ObserveImmutableSourceRetirement(ctx, reporter, proof); err != nil {
			t.Fatal(err)
		}
	}
	retired := New(client, nil)
	if err := retired.LoadPoolConfig(ctx); err != nil {
		t.Fatal(err)
	}
	pool = retired.pools.pools[2]
	pg = pool.PoolPgMap.PgMap["0"]
	if !sameOrderedMembers(pg.ImmutableTransition.RetiredSources, []int{1, 2, 3}) ||
		!sameOrderedMembers(pg.OsdList, sources) || pool.PoolPgMap.Version != 5 ||
		publishedPlacementEpoch(pool.Mode, pg.PlacementEpoch) != 1 {
		t.Fatal("retirement did not survive restart independently of active placement")
	}
	for id, osd := range state.osds.Osdinfo {
		retired.osds.Osdinfo[id] = osd
	}
	for id := int32(1); id <= 5; id++ {
		desired, err := retired.DesiredOSDState(ctx, settings.New(client), id)
		if err != nil {
			t.Fatal(err)
		}
		work := desired.GetPgMap().GetPgs()[2].GetPi()[0].GetMigrationWork()
		if work.GetActivateTarget() != (id == 1 || id == 2 || id == 4) {
			t.Fatalf("unexpected activation instruction for OSD %d", id)
		}
	}
	if err := completionLeader.ObserveImmutableTargetCompletion(ctx, 3, targetProof); err == nil {
		t.Fatal("accepted activation from source-only OSD")
	}
	for _, reporter := range []int32{4, 1, 4} {
		if err := completionLeader.ObserveImmutableTargetCompletion(ctx, reporter, targetProof); err != nil {
			t.Fatal(err)
		}
	}
	if err := retired.LoadPoolConfig(ctx); err != nil {
		t.Fatal(err)
	}
	pool = retired.pools.pools[2]
	pg = pool.PoolPgMap.PgMap["0"]
	if !sameOrderedMembers(pg.ImmutableTransition.ActiveTargets, []int{1, 4}) ||
		!sameOrderedMembers(pg.OsdList, sources) || pool.PoolPgMap.Version != 5 ||
		publishedPlacementEpoch(pool.Mode, pg.PlacementEpoch) != 1 {
		t.Fatal("partial activation acknowledgements must survive restart without publishing the placement")
	}
	if err := client.Revoke(ctx, completionLease); err != nil {
		t.Fatal(err)
	}
	if err := completionLeader.ObserveImmutableTargetCompletion(ctx, 2, targetProof); !errors.Is(err, metadata.ErrFenceLost) {
		t.Fatalf("stale leader published placement: %v", err)
	}
	if rejected := completionLeader.pools.pools[2]; rejected.PoolPgMap.Version != 5 ||
		!sameOrderedMembers(rejected.PoolPgMap.PgMap["0"].OsdList, sources) {
		t.Fatal("failed publication changed the in-memory layout")
	}
	publishLease, err := client.Grant(ctx, 15)
	if err != nil {
		t.Fatal(err)
	}
	publishRevision, err := client.AcquireLeaseKey(ctx, "/test/transition-leader", "publish leader", publishLease)
	if err != nil || publishRevision <= completionRevision {
		t.Fatalf("acquire publish leader: revision %d, error %v", publishRevision, err)
	}
	publisher := New(client.WithFence("/test/transition-leader", publishRevision), nil)
	if err := publisher.LoadPoolConfig(ctx); err != nil {
		t.Fatal(err)
	}
	for id, osd := range state.osds.Osdinfo {
		publisher.osds.Osdinfo[id] = osd
	}
	if err := publisher.ObserveImmutableTargetCompletion(ctx, 2, targetProof); err != nil {
		t.Fatal(err)
	}
	if err := retired.LoadPoolConfig(ctx); err != nil {
		t.Fatal(err)
	}
	pool = retired.pools.pools[2]
	pg = pool.PoolPgMap.PgMap["0"]
	if pg.ImmutableTransition != nil || !sameOrderedMembers(pg.OsdList, []int{4, 1, 2}) ||
		pool.PoolPgMap.Version != 6 || pg.Version != 6 || pg.PlacementEpoch != 2 {
		t.Fatalf("published layout was not durable: %+v", pg)
	}
	if err := publisher.ObserveImmutableTargetCompletion(ctx, 2, targetProof); err != nil {
		t.Fatal(err)
	}
	if err := publisher.ObserveImmutableSeal(ctx, 3, proof); err != nil {
		t.Fatal(err)
	}
	if err := publisher.ObserveImmutableSourceRetirement(ctx, 3, proof); err != nil {
		t.Fatal(err)
	}
	public, err = publisher.ProcessGetPgMapMessage(ctx, nil, false)
	if err != nil || len(public.GetPgs()[2].GetPi()) != 1 {
		t.Fatalf("missing published PG: %+v, %v", public, err)
	}
	info := public.GetPgs()[2].GetPi()[0]
	if info.GetVersion() != 6 || info.GetPlacementEpoch() != 2 ||
		!reflect.DeepEqual(info.GetOsdid(), []int32{4, 1, 2}) || info.GetMigrationWork() != nil || info.GetSealSource() {
		t.Fatalf("incorrect public placement after commit and retransmission: %+v", info)
	}
}
