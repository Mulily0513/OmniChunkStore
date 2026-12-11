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
	if _, err := ProcessCreatePoolMessage(context.Background(), nil, "invalid", 3, 2, "osd", "", msg.PoolMode(99), 0); err == nil {
		t.Fatal("unknown pool mode accepted")
	}
}

func TestRejectInvalidImmutableMinCopyBeforePoolCreation(t *testing.T) {
	for _, test := range []struct {
		name    string
		mode    msg.PoolMode
		minimum int
	}{
		{"negative", msg.PoolMode_IMMUTABLE, -1},
		{"above replica count", msg.PoolMode_IMMUTABLE, 4},
		{"mutable pool", msg.PoolMode_MUTABLE, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			poolID, err := ProcessCreatePoolMessage(context.Background(), nil, "invalid", 3, 2, "osd", "", test.mode, test.minimum)
			if err == nil || poolID != -1 {
				t.Fatalf("invalid min copy accepted: pool=%d, err=%v", poolID, err)
			}
		})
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
