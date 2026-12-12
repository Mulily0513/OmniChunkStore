package placement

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
	// Must reject before any mutation or access to the metadata client.
	if _, err := ProcessCreatePoolMessage(context.Background(), nil, "invalid", 3, 2, "osd", "", msg.PoolMode(99)); err == nil {
		t.Fatal("unknown pool mode accepted")
	}
}

func TestImmutableRequiresThreeReplicas(t *testing.T) {
	for _, size := range []int{1, 2, 4} {
		if poolID, err := ProcessCreatePoolMessage(context.Background(), nil, "invalid", size, 2, "osd", "", msg.PoolMode_IMMUTABLE); err == nil || poolID != -1 {
			t.Fatalf("accepted %d replicas: pool=%d, err=%v", size, poolID, err)
		}
	}
}

func TestPgHealthByPoolMode(t *testing.T) {
	AllOSDInfo.RwMutex.Lock()
	previous := AllOSDInfo.Osdinfo
	AllOSDInfo.Osdinfo = map[OSDID]*OSDInfo{
		1: {IsIn: true, IsUp: true}, 2: {IsIn: true, IsUp: true}, 3: {IsIn: true, IsUp: true},
	}
	AllOSDInfo.RwMutex.Unlock()
	t.Cleanup(func() {
		AllOSDInfo.RwMutex.Lock()
		AllOSDInfo.Osdinfo = previous
		AllOSDInfo.RwMutex.Unlock()
	})

	members := []int{1, 2, 3}
	immutable := PGConfig{OsdList: members, PgState: PgActive}
	mutable := PGConfig{OsdList: members, PgState: PgCreating}
	for _, step := range []struct {
		id      OSDID
		up, in  bool
		imm, rw PGSTATE
	}{
		{3, false, true, PgUndersize, PgCreating | PgUndersize},
		{2, false, true, PgUndersize, PgCreating | PgDown},
		{1, true, false, PgDown, PgCreating | PgDown},
		{2, true, true, PgUndersize, PgCreating | PgUndersize},
		{3, true, true, PgUndersize, PgCreating},
		{1, true, true, PgActive, PgCreating},
	} {
		osd := AllOSDInfo.Osdinfo[step.id]
		osd.RwMutex.Lock()
		osd.IsUp, osd.IsIn = step.up, step.in
		osd.RwMutex.Unlock()
		reconcilePgHealth(&immutable, 3, true)
		reconcilePgHealth(&mutable, 3, false)
		if immutable.PgState != step.imm || mutable.PgState != step.rw {
			t.Fatalf("OSD %d up=%v in=%v: Immutable=%v Mutable=%v, want %v/%v", step.id, step.up, step.in,
				immutable.PgState, mutable.PgState, step.imm, step.rw)
		}
		if reconcilePgHealth(&immutable, 3, true) || reconcilePgHealth(&mutable, 3, false) {
			t.Fatal("an unchanged health snapshot must not trigger another map update")
		}
	}
	if state := pgHealth([]int{1, 1, 2}, 3, true); state != PgUndersize {
		t.Fatalf("duplicate replica counted toward write availability: %v", state)
	}
}

func TestImmutableRejectsMemberChangeCompletion(t *testing.T) {
	pool := &PoolConfig{Mode: msg.PoolMode_IMMUTABLE, PoolPgMap: PoolPGsConfig{
		Version: 1, PgMap: map[string]PGConfig{"0": {Version: 1, OsdList: []int{1, 2, 3}}},
	}}
	AllPools.RwMutex.Lock()
	old := AllPools.pools
	AllPools.pools = map[PoolID]*PoolConfig{2: pool}
	AllPools.RwMutex.Unlock()
	defer func() { AllPools.RwMutex.Lock(); AllPools.pools = old; AllPools.RwMutex.Unlock() }()

	if err := ProcessPgMemberChangeFinish(context.Background(), nil, 0, 2, 0, []int{1, 2, 4}); err == nil {
		t.Fatal("accepted Immutable PG membership change")
	}
	pg := pool.PoolPgMap.PgMap["0"]
	if pool.PoolPgMap.Version != 1 || pg.Version != 1 || len(pg.OsdList) != 3 ||
		pg.OsdList[0] != 1 || pg.OsdList[1] != 2 || pg.OsdList[2] != 3 {
		t.Fatalf("rejected membership change modified placement: %+v", pool.PoolPgMap)
	}
}

func TestImmutableRejectsLeaderElectionDuringRemap(t *testing.T) {
	pg := PGConfig{Version: 1, OsdList: []int{1, 2, 3}, NewOsdList: []int{1, 2, 4}, CoreIndex: 1, NewCoreIndex: 2}
	pg.SetPgState(PgRemapped)
	pool := &PoolConfig{Mode: msg.PoolMode_IMMUTABLE, PoolPgMap: PoolPGsConfig{
		Version: 1, PgMap: map[string]PGConfig{"0": pg},
	}}
	AllPools.RwMutex.Lock()
	old := AllPools.pools
	AllPools.pools = map[PoolID]*PoolConfig{2: pool}
	AllPools.RwMutex.Unlock()
	defer func() { AllPools.RwMutex.Lock(); AllPools.pools = old; AllPools.RwMutex.Unlock() }()

	if err := ProcessLeaderBeElected(context.Background(), nil, 1, 2, 0, []int{1, 2, 4}, nil); err == nil {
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
	AllPools.RwMutex.Lock()
	old := AllPools.pools
	AllPools.pools = map[PoolID]*PoolConfig{
		1: {Poolid: 1, Name: "existing", PoolPgMap: PoolPGsConfig{Version: 2}},
		2: {Poolid: 2, Name: "new", Mode: msg.PoolMode_IMMUTABLE, PoolPgMap: PoolPGsConfig{Version: 1,
			PgMap: map[string]PGConfig{"0": {Version: 1, OsdList: []int{1, 2, 3}}}}},
	}
	AllPools.RwMutex.Unlock()
	defer func() { AllPools.RwMutex.Lock(); AllPools.pools = old; AllPools.RwMutex.Unlock() }()
	known := map[int32]int64{1: 2}
	filtered, err := ProcessGetPgMapMessage(context.Background(), known, false)
	if err != nil || filtered.Pgs[2] != nil {
		t.Fatalf("client filter changed: %v", err)
	}
	discovery, err := ProcessGetPgMapMessage(context.Background(), known, true)
	if err != nil || discovery.Pgs[2] == nil || len(discovery.Pgs[2].Pi) != 1 || discovery.Pgs[2].Pi[0].Mode != msg.PoolMode_IMMUTABLE {
		t.Fatalf("new pool not discovered: %+v, %v", discovery, err)
	}
	if len(known) != 1 {
		t.Fatal("request version vector was mutated")
	}
}
