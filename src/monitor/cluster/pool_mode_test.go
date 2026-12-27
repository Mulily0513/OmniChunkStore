package cluster

import (
	"context"
	"encoding/json"
	msg "monitor/transport/protocol/generated"
	"testing"
)

func TestPoolModePersistence(t *testing.T) {
	var legacy PoolConfig
	if err := json.Unmarshal([]byte(`{"name":"old","poolid":1}`), &legacy); err != nil || legacy.Mode != msg.PoolMode_MUTABLE {
		t.Fatalf("legacy pool must remain mutable: %v, %v", legacy.Mode, err)
	}
	encoded, err := json.Marshal(&PoolConfig{Mode: msg.PoolMode_IMMUTABLE})
	if err != nil {
		t.Fatal(err)
	}
	var restored PoolConfig
	if err := json.Unmarshal(encoded, &restored); err != nil || restored.Mode != msg.PoolMode_IMMUTABLE {
		t.Fatalf("immutable mode not restored: %v, %v", restored.Mode, err)
	}
}

func TestRejectUnknownPoolMode(t *testing.T) {
	c := New(nil, nil)
	// Must reject before any mutation or access to the metadata client.
	if _, err := c.ProcessCreatePoolMessage(context.Background(), "invalid", 3, 2, "osd", "", msg.PoolMode(99), nil); err == nil {
		t.Fatal("unknown pool mode accepted")
	}
}

func TestLegacyImmutableRequiresThreeReplicas(t *testing.T) {
	c := New(nil, nil)
	for _, size := range []int{1, 2, 4} {
		if poolID, err := c.ProcessCreatePoolMessage(context.Background(), "invalid", size, 2, "osd", "", msg.PoolMode_IMMUTABLE, nil); err == nil || poolID != -1 {
			t.Fatalf("accepted %d replicas: pool=%d, err=%v", size, poolID, err)
		}
	}
}

func TestVersionedImmutableRequiresEveryReplica(t *testing.T) {
	for size := uint32(1); size <= 3; size++ {
		policy := &msg.ReplicationPolicy{Version: 1, Replicas: size, WriteAcks: size}
		if err := validateReplication(msg.PoolMode_IMMUTABLE, int(size), policy); err != nil {
			t.Fatal(err)
		}
		policy.WriteAcks--
		if err := validateReplication(msg.PoolMode_IMMUTABLE, int(size), policy); err == nil {
			t.Fatalf("accepted %d/%d using the all-ACK policy version", policy.WriteAcks, size)
		}
	}
}

func TestQuorumPolicyRequiresVersionTwoAndThreeDistinctPlacementSlots(t *testing.T) {
	policy := &msg.ReplicationPolicy{Version: 2, Replicas: 3, WriteAcks: 2}
	if err := validateReplication(msg.PoolMode_IMMUTABLE, 3, policy); err != nil {
		t.Fatal(err)
	}
	if validateReplication(msg.PoolMode_IMMUTABLE, 2, policy) == nil || validateReplication(msg.PoolMode_MUTABLE, 3, policy) == nil {
		t.Fatal("accepted quorum policy in an incompatible pool")
	}
}

func TestErasurePolicyRequiresVersionedImmutableLayout(t *testing.T) {
	for _, layout := range []msg.ErasurePolicy{
		{Version: 1, Data: 2, Parity: 1},
		{Version: 1, Data: 4, Parity: 2},
		{Version: 1, Data: 8, Parity: 2},
	} {
		size := int(layout.Data + layout.Parity)
		policy := &msg.ReplicationPolicy{Version: 3, Erasure: &layout}
		if err := validateReplication(msg.PoolMode_IMMUTABLE, size, policy); err != nil {
			t.Fatal(err)
		}
		if validateReplication(msg.PoolMode_MUTABLE, size, policy) == nil ||
			validateReplication(msg.PoolMode_IMMUTABLE, size-1, policy) == nil {
			t.Fatalf("accepted EC layout for wrong pool mode or placement size: %v", policy)
		}
		policy.Version = 1
		if validateReplication(msg.PoolMode_IMMUTABLE, size, policy) == nil {
			t.Fatalf("accepted EC layout with a replica policy version: %v", policy)
		}
	}
}

func TestPgHealthByPoolMode(t *testing.T) {
	c := New(nil, nil)
	c.osds.RwMutex.Lock()
	previous := c.osds.Osdinfo
	c.osds.Osdinfo = map[OSDID]*OSDInfo{
		1: {IsIn: true, IsUp: true}, 2: {IsIn: true, IsUp: true}, 3: {IsIn: true, IsUp: true},
	}
	c.osds.RwMutex.Unlock()
	t.Cleanup(func() {
		c.osds.RwMutex.Lock()
		c.osds.Osdinfo = previous
		c.osds.RwMutex.Unlock()
	})

	members := []int{1, 2, 3}
	immutable := PGConfig{OsdList: members, PgState: PgActive}
	erasure := PGConfig{OsdList: members, PgState: PgActive}
	mutable := PGConfig{OsdList: members, PgState: PgCreating}
	for _, step := range []struct {
		id          OSDID
		up, in      bool
		imm, ec, rw PGSTATE
	}{
		{3, false, true, PgUndersize, PgUndersize, PgCreating | PgUndersize},
		{2, false, true, PgUndersize, PgDown, PgCreating | PgDown},
		{1, true, false, PgDown, PgDown, PgCreating | PgDown},
		{2, true, true, PgUndersize, PgDown, PgCreating | PgUndersize},
		{3, true, true, PgUndersize, PgUndersize, PgCreating},
		{1, true, true, PgActive, PgActive, PgCreating},
	} {
		osd := c.osds.Osdinfo[step.id]
		osd.IsUp, osd.IsIn = step.up, step.in
		c.reconcilePgHealth(&immutable, 3, true, 1)
		c.reconcilePgHealth(&erasure, 3, true, 2)
		c.reconcilePgHealth(&mutable, 3, false, 0)
		if immutable.PgState != step.imm || erasure.PgState != step.ec || mutable.PgState != step.rw {
			t.Fatalf("OSD %d up=%v in=%v: replicas=%v EC=%v mutable=%v, want %v/%v/%v", step.id, step.up, step.in,
				immutable.PgState, erasure.PgState, mutable.PgState, step.imm, step.ec, step.rw)
		}
		if c.reconcilePgHealth(&immutable, 3, true, 1) || c.reconcilePgHealth(&erasure, 3, true, 2) ||
			c.reconcilePgHealth(&mutable, 3, false, 0) {
			t.Fatal("an unchanged health snapshot must not trigger another map update")
		}
	}
	if state := c.pgHealth([]int{1, 1, 2}, 3, true, 1); state != PgUndersize {
		t.Fatalf("duplicate replica counted toward write availability: %v", state)
	}
}

func TestImmutableRejectsMemberChangeCompletion(t *testing.T) {
	c := New(nil, nil)
	pool := &PoolConfig{Mode: msg.PoolMode_IMMUTABLE, PoolPgMap: PoolPGsConfig{
		Version: 1, PgMap: map[string]PGConfig{"0": {Version: 1, OsdList: []int{1, 2, 3}}},
	}}
	c.pools.RwMutex.Lock()
	old := c.pools.pools
	c.pools.pools = map[PoolID]*PoolConfig{2: pool}
	c.pools.RwMutex.Unlock()
	defer func() { c.pools.RwMutex.Lock(); c.pools.pools = old; c.pools.RwMutex.Unlock() }()

	if err := c.ObservePGMembership(context.Background(), 1, &msg.OSDObservedPG{PoolId: 2, CommittedMembershipIndex: 1, CommittedMembers: []int32{1, 2, 4}}); err == nil {
		t.Fatal("accepted Immutable PG membership change")
	}
	pg := pool.PoolPgMap.PgMap["0"]
	if pool.PoolPgMap.Version != 1 || pg.Version != 1 || len(pg.OsdList) != 3 ||
		pg.OsdList[0] != 1 || pg.OsdList[1] != 2 || pg.OsdList[2] != 3 {
		t.Fatalf("rejected membership change modified placement: %+v", pool.PoolPgMap)
	}
}

func TestImmutablePoolCommitRejectsUnfencedPlacementChanges(t *testing.T) {
	ctx := context.Background()
	state := New(nil, nil)
	initial := &PoolConfig{Poolid: 2, Mode: msg.PoolMode_IMMUTABLE, PoolPgMap: PoolPGsConfig{
		Version: 1, PgMap: map[string]PGConfig{"0": {Version: 1, OsdList: []int{1, 2, 3}}},
	}}
	state.pools.pools[2] = initial
	for _, test := range []struct {
		name string
		edit func(*PGConfig)
	}{
		{"replace member", func(pg *PGConfig) { pg.OsdList = []int{1, 2, 4} }},
		{"reorder slots", func(pg *PGConfig) { pg.OsdList = []int{2, 1, 3} }},
		{"move shard", func(pg *PGConfig) { pg.CoreIndex = 1 }},
		{"stage replacement", func(pg *PGConfig) { pg.NewOsdList = []int{1, 2, 4} }},
		{"set remap bit", func(pg *PGConfig) { pg.SetPgState(PgRemapped) }},
		{"publish mutable proof", func(pg *PGConfig) { pg.ConfirmedMembershipIndex = 2 }},
		{"advance placement epoch", func(pg *PGConfig) { pg.PlacementEpoch = 2 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			next := clonePool(initial)
			pg := next.PoolPgMap.PgMap["0"]
			test.edit(&pg)
			next.PoolPgMap.PgMap["0"] = pg
			if err := state.commitPool(ctx, next); err == nil || state.pools.pools[2] != initial {
				t.Fatalf("unfenced placement bypassed the durable commit guard: %v", err)
			}
		})
	}
	health := clonePool(initial)
	pg := health.PoolPgMap.PgMap["0"]
	pg.SetPgState(PgUndersize)
	pg.Version++
	health.PoolPgMap.PgMap["0"] = pg
	if err := validateFixedPlacement(initial, health); err != nil {
		t.Fatalf("health-only map change rejected: %v", err)
	}
}

func TestImmutableRejectsLeaderElectionDuringRemap(t *testing.T) {
	c := New(nil, nil)
	pg := PGConfig{Version: 1, OsdList: []int{1, 2, 3}, NewOsdList: []int{1, 2, 4}, CoreIndex: 1, NewCoreIndex: 2}
	pg.SetPgState(PgRemapped)
	pool := &PoolConfig{Mode: msg.PoolMode_IMMUTABLE, PoolPgMap: PoolPGsConfig{
		Version: 1, PgMap: map[string]PGConfig{"0": pg},
	}}
	c.pools.RwMutex.Lock()
	old := c.pools.pools
	c.pools.pools = map[PoolID]*PoolConfig{2: pool}
	c.pools.RwMutex.Unlock()
	defer func() { c.pools.RwMutex.Lock(); c.pools.pools = old; c.pools.RwMutex.Unlock() }()

	if err := c.ObservePGLeader(context.Background(), 1, &msg.OSDObservedPG{PoolId: 2, LeaderId: 1, Term: 1, ShardId: 1, Members: []int32{1, 2, 4}}); err == nil {
		t.Fatal("accepted leader election for Immutable PG")
	}
	actual := pool.PoolPgMap.PgMap["0"]
	if pool.PoolPgMap.Version != 1 || actual.Version != 1 || !actual.PgInState(PgRemapped) ||
		actual.CoreIndex != 1 || actual.NewCoreIndex != 2 || !Compare_arry(actual.OsdList, []int{1, 2, 3}) ||
		!Compare_arry(actual.NewOsdList, []int{1, 2, 4}) {
		t.Fatalf("rejected election modified placement: %+v", pool.PoolPgMap)
	}
}

func TestOSDDiscoversNewPools(t *testing.T) {
	c := New(nil, nil)
	c.pools.RwMutex.Lock()
	old := c.pools.pools
	c.pools.pools = map[PoolID]*PoolConfig{
		1: {Poolid: 1, Name: "existing", PoolPgMap: PoolPGsConfig{Version: 2}},
		2: {Poolid: 2, Name: "new", Mode: msg.PoolMode_IMMUTABLE, PoolPgMap: PoolPGsConfig{Version: 1,
			PgMap: map[string]PGConfig{"0": {Version: 1, OsdList: []int{1, 2, 3}}}}},
	}
	c.pools.RwMutex.Unlock()
	defer func() { c.pools.RwMutex.Lock(); c.pools.pools = old; c.pools.RwMutex.Unlock() }()
	known := map[int32]int64{1: 2}
	filtered, err := c.ProcessGetPgMapMessage(context.Background(), known, false)
	if err != nil || filtered.Pgs[2] != nil {
		t.Fatalf("client filter changed: %v", err)
	}
	discovery, err := c.ProcessGetPgMapMessage(context.Background(), known, true)
	if err != nil || discovery.Pgs[2] == nil || len(discovery.Pgs[2].Pi) != 1 || discovery.Pgs[2].Pi[0].Mode != msg.PoolMode_IMMUTABLE {
		t.Fatalf("new pool not discovered: %+v, %v", discovery, err)
	}
	if epoch := discovery.Pgs[2].Pi[0].PlacementEpoch; epoch != initialPlacementEpoch {
		t.Fatalf("legacy fixed placement must publish its initial epoch: %d", epoch)
	}
	updated := c.pools.pools[2]
	pg := updated.PoolPgMap.PgMap["0"]
	pg.Version = 8
	pg.PlacementEpoch = initialPlacementEpoch
	updated.PoolPgMap.PgMap["0"] = pg
	updated.PoolPgMap.Version = 9
	refresh, err := c.ProcessGetPgMapMessage(context.Background(), map[int32]int64{2: 1}, false)
	if err != nil || refresh.Pgs[2] == nil || len(refresh.Pgs[2].Pi) != 1 || refresh.Pgs[2].Pi[0].GetVersion() != 8 || refresh.Pgs[2].Pi[0].GetPlacementEpoch() != initialPlacementEpoch {
		t.Fatalf("placement epoch must be independent of PG and pool map revisions: %+v, %v", refresh, err)
	}
	if len(known) != 1 {
		t.Fatal("request version vector was mutated")
	}
}
