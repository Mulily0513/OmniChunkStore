/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"

	"monitor/observability"
	"monitor/transport/protocol/generated"
)

const (
	// MinPoolNum defines min pool number, from 1.
	MinPoolNum = 1
	// MinPGID defines min PG ID, 0 or 1.
	MinPGID = uint64(0)
)

// PGID is the PG ID in each pool. Excluding pool number.
// TODO: now use string in etcd.
type PGID uint64

// PGsConfig 7/pools/$PGID, output.
// put pgmap in on key/value pair so we cant version it golablly
// Example: {"version":123,"pgmap":{"1_1":[1,2,3],"1_2":[2,3,4]}}
//
//	means pool 1, pg 1 osd [1,2,3], pg 2 osd [2,3,4]
//
// TODO: for each pool or any incremental update?
type PoolPGsConfig struct {
	Version int64               `json:"version,omitempty"`
	PgMap   map[string]PGConfig `json:"pgmap,omitempty"`
}

// PGConfig for each pg in /config/pgmap, output.
// Example: {"1":[1,2,3]}
// TODO: use OSDID, not string. It requires parse change.
// type PGConfig []int
type PGConfig struct {
	ObservedLeaderID         int32                `json:"observed_leader_id,omitempty"`
	ConfirmedMembershipIndex uint64               `json:"confirmed_membership_index,omitempty"`
	ObservedLeaderTerm       uint64               `json:"observed_leader_term,omitempty"`
	Version                  int64                `json:"version,omitempty"`
	PlacementEpoch           uint64               `json:"placement_epoch,omitempty"`
	ImmutableTransition      *immutableTransition `json:"immutable_transition,omitempty"`
	PgState                  PGSTATE              `json:"pgstate,omitempty"`
	CoreIndex                uint32               `json:"coreindex,omitempty"`
	OsdList                  []int                `json:"osdlist,omitempty"`
	NewCoreIndex             uint32               `json:"newcoreindex,omitempty"`
	NewOsdList               []int                `json:"newosdlist,omitempty"`
}

// PoolID defines pool ID.
type PoolID int32

// FailureDomain defined for crush.
type FailureDomain string

func (domain FailureDomain) String() string {
	return string(domain)
}

var validFailureDomainMap = map[string]bool{"osd": true, "host": true, "rack": true, "root": true}

func (domain FailureDomain) IsValid() bool {
	if valid := validFailureDomainMap[domain.String()]; valid {
		return true
	}

	return false
}

// PoolConfig for each pool in /config/pools.
// use string for id too
type PoolConfig struct {
	Mode          msg.PoolMode `json:"mode,omitempty"`
	RwMutex       sync.RWMutex
	Poolid        int                    `json:"poolid,omitempty"`
	Name          string                 `json:"name,omitempty"`
	PGSize        int                    `json:"pg_size,omitempty"`
	PGCount       int                    `json:"pg_count,omitempty"`
	FailureDomain string                 `json:"failure_domain,omitempty"`
	Root          string                 `json:"root,omitempty"`
	PoolPgMap     PoolPGsConfig          `json:"poolpgmap,omitempty"`
	Replication   *msg.ReplicationPolicy `json:"replication,omitempty"`
}

func validateReplication(mode msg.PoolMode, size int, replication *msg.ReplicationPolicy) error {
	if mode == msg.PoolMode_MUTABLE && replication == nil {
		return nil
	}
	if mode != msg.PoolMode_IMMUTABLE {
		return fmt.Errorf("replication policy requires an immutable pool")
	}
	if replication == nil {
		if size == 3 {
			return nil
		}
		return fmt.Errorf("legacy immutable policy requires three replicas")
	}
	if ec := replication.Erasure; ec != nil {
		validLayout := (ec.Data == 2 && ec.Parity == 1) || ((ec.Data == 4 || ec.Data == 8) && ec.Parity == 2)
		if replication.Version != 3 || replication.Replicas != 0 || replication.WriteAcks != 0 ||
			ec.Version != 1 || !validLayout || size != int(ec.Data+ec.Parity) {
			return fmt.Errorf("unsupported erasure policy: version=%d layout=%d data=%d parity=%d pg_size=%d",
				replication.Version, ec.Version, ec.Data, ec.Parity, size)
		}
		return nil
	}
	allReplicas := replication.Version == 1 && size >= 1 && size <= 3 && replication.Replicas == uint32(size) && replication.WriteAcks == replication.Replicas
	quorum := replication.Version == 2 && size == 3 && replication.Replicas == 3 && replication.WriteAcks == 2
	if !allReplicas && !quorum {
		return fmt.Errorf("unsupported immutable replication policy: version=%d replicas=%d write_acks=%d pg_size=%d",
			replication.Version, replication.Replicas, replication.WriteAcks, size)
	}
	return nil
}

type PoolsInfo struct {
	RwMutex sync.RWMutex
	pools   map[PoolID]*PoolConfig
}

// 已经包含了pg的分配表

type pgTaskKey struct {
	poolID PoolID
	pgID   string
}

type pgTask struct {
	osdid       int
	stateSwitch STATESWITCH
}

/*
 * 设置pg的状态, 参数state只能是PgCreating、PgActive、PgUndersize、PgDown和PgRemapped中的一种
 * pg状态可以共存的几种情况：
 *     PgCreating | PgUndersize
 *     PgCreating | PgDown
 *     PgUndersize | PgRemapped
 *     PgDown | PgRemapped
 */
func (pg *PGConfig) SetPgState(state PGSTATE) {
	switch state {
	case PgCreating:
		pg.PgState = pg.PgState &^ PgActive
		pg.PgState = pg.PgState &^ PgRemapped
		pg.PgState |= state
	case PgActive:
		pg.PgState = state
	case PgUndersize:
		pg.PgState = pg.PgState &^ PgActive
		pg.PgState = pg.PgState &^ PgDown
		pg.PgState |= state
	case PgDown:
		pg.PgState = pg.PgState &^ PgActive
		pg.PgState = pg.PgState &^ PgUndersize
		pg.PgState |= state
	case PgRemapped:
		pg.PgState = pg.PgState &^ PgActive
		pg.PgState = pg.PgState &^ PgCreating
		pg.PgState |= state
	}
}

/*
 * 复位pg的状态, 参数state只能是PgCreating、PgActive、PgUndersize、PgDown和PgRemapped中的一种
 */
func (pg *PGConfig) UnsetPgState(state PGSTATE) {
	if state == PgCreating ||
		state == PgActive ||
		state == PgUndersize ||
		state == PgDown ||
		state == PgRemapped {
		pg.PgState = pg.PgState &^ state
	}
}

/*
 * 检查pg是否处于参数state所示状态
 */
func (pg *PGConfig) PgInState(state PGSTATE) bool {
	if state == PgCreating ||
		state == PgActive ||
		state == PgUndersize ||
		state == PgDown ||
		state == PgRemapped {
		return (pg.PgState & state) != 0
	}
	return false
}

func (c *Cluster) GetPoolPgNum() (int32, int32, *msg.PgStateInfo) {
	poolNum := 0
	pgNUm := 0
	pgstat := &msg.PgStateInfo{}

	var pool_array []PoolID
	c.pools.RwMutex.RLock()
	for poolID := range c.pools.pools {
		pool_array = append(pool_array, poolID)
	}
	c.pools.RwMutex.RUnlock()

	poolNum = 0
	for _, poolID := range pool_array {
		c.pools.RwMutex.RLock()
		pool, ok := c.pools.pools[poolID]
		if !ok {
			c.pools.RwMutex.RUnlock()
			continue
		}
		pool.RwMutex.RLock()
		c.pools.RwMutex.RUnlock()

		poolNum += 1
		pgNUm += len(pool.PoolPgMap.PgMap)
		for _, pg := range pool.PoolPgMap.PgMap {
			if pg.PgInState(PgCreating) && pg.PgInState(PgUndersize) {
				pgstat.CreatingUndersizeNum += 1
			} else if pg.PgInState(PgCreating) && pg.PgInState(PgDown) {
				pgstat.CreatingDownNum += 1
			} else if pg.PgInState(PgUndersize) && pg.PgInState(PgRemapped) {
				pgstat.UndersizeRemapNum += 1
			} else if pg.PgInState(PgDown) && pg.PgInState(PgRemapped) {
				pgstat.DownRemapNum += 1
			} else if pg.PgInState(PgCreating) {
				pgstat.CreatingNum += 1
			} else if pg.PgInState(PgActive) {
				pgstat.ActiveNum += 1
			} else if pg.PgInState(PgUndersize) {
				pgstat.UndersizeNum += 1
			} else if pg.PgInState(PgDown) {
				pgstat.DownNum += 1
			} else if pg.PgInState(PgRemapped) {
				pgstat.RemapNum += 1
			}
		}
		pool.RwMutex.RUnlock()
	}
	return int32(poolNum), int32(pgNUm), pgstat
}

// findUsablePoolId finds the first available pool id
// we don't reuse pool ids, so it always increasing
// poll deletions are rare, we are safe to use int32.
func (c *Cluster) findUsablePoolId() PoolID {
	return PoolID(c.lastSeenPoolId + 1)
}

// Example: /config/pools/pool/1 '{"poolid": 1, "name":"testpool","pg_size":3, "pg_count":256,"failure_domain":"host"}'
// Example: /config/pools/pool/2 '{"poolid": 2, "name":"testpool2","pg_size":3, "pg_count":256,"failure_domain":"host"}'
// poolid is somewhat redunant?
// call it on start
func (c *Cluster) LoadPoolConfig(ctx context.Context) (err error) {
	c.lastSeenPoolId = 0
	c.pools.pools = make(map[PoolID]*PoolConfig)
	c.pgTasks = make(map[pgTaskKey]*CommonQueue)

	kvs, getErr := c.metadata.GetWithPrefix(ctx, ConfigPoolsKeyPrefix)
	if getErr != nil {
		observability.Error(ctx, getErr)
		return getErr
	}

	if len(kvs) == 0 {
		observability.Info(ctx, "no pool created yet")
		return nil
	}

	for _, kv := range kvs {
		observability.Info(ctx, "pool key:", kv.Key, ", value:", string(kv.Value))

		k := string(kv.Key)
		poolID, err := strconv.Atoi(strings.TrimPrefix(k, ConfigPoolsKeyPrefix))
		if err != nil {
			observability.Info(ctx, "failed to get poolId")
			continue
		}

		var poolConfig PoolConfig
		if jerr := json.Unmarshal([]byte(kv.Value), &poolConfig); jerr != nil {
			observability.Error(ctx, jerr, string(kv.Key), string(kv.Value))
			return jerr
		}
		if err := validateReplication(poolConfig.Mode, poolConfig.PGSize, poolConfig.Replication); err != nil {
			return fmt.Errorf("pool %d: %w", poolID, err)
		}
		if err := validateFixedPlacement(nil, &poolConfig); err != nil {
			return err
		}

		c.pools.RwMutex.Lock()
		c.pools.pools[PoolID(poolID)] = &poolConfig
		c.pools.RwMutex.Unlock()

		if c.lastSeenPoolId < int32(poolID) {
			c.lastSeenPoolId = int32(poolID)
		}

		for pgid, _ := range poolConfig.PoolPgMap.PgMap {
			c.pgTasks[pgTaskKey{PoolID(poolID), pgid}] = NewQueue()
		}

		observability.Debug(ctx, "pool", poolID)
	}

	observability.Info(ctx, "loadPoolConfig done")
	// for k, v := range c.pools {
	// observability.Info(ctx, k, v)
	// }

	return nil
}

func (c *Cluster) ProcessCreatePoolMessage(ctx context.Context, name string, size int, pc int, fd string, root string, mode msg.PoolMode, replication *msg.ReplicationPolicy) (int32, error) {
	if mode != msg.PoolMode_MUTABLE && mode != msg.PoolMode_IMMUTABLE {
		return -1, EInternalError
	}
	if err := validateReplication(mode, size, replication); err != nil {
		return -1, err
	}
	c.mutation.Lock()
	defer c.mutation.Unlock()
	c.pools.RwMutex.RLock()
	for _, pool := range c.pools.pools {
		if name == pool.Name {
			c.pools.RwMutex.RUnlock()
			return -1, EPoolAlreadyExists
		}
	}
	pid := c.findUsablePoolId()
	c.pools.RwMutex.RUnlock()
	c.osds.RwMutex.RLock()
	coreNum := c.osdCoreNum
	c.osds.RwMutex.RUnlock()

	pool := &PoolConfig{
		Mode: mode, Poolid: int(pid), Name: name, PGSize: size, PGCount: pc,
		FailureDomain: fd, Root: root,
	}
	if replication != nil {
		pool.Replication = &msg.ReplicationPolicy{Version: replication.Version, Replicas: replication.Replicas, WriteAcks: replication.WriteAcks}
		if ec := replication.Erasure; ec != nil {
			pool.Replication.Erasure = &msg.ErasurePolicy{Version: ec.Version, Data: ec.Data, Parity: ec.Parity}
		}
	}
	pgs, err := c.CreatePgs(ctx, pool, coreNum)
	if err != nil {
		return -1, err
	}
	pool.PoolPgMap = PoolPGsConfig{Version: 1, PgMap: *pgs}
	encoded, err := json.Marshal(pool)
	if err != nil {
		observability.Error(ctx, err)
		return -1, EInternalError
	}
	key := fmt.Sprintf("%s%d", ConfigPoolsKeyPrefix, pid)
	if err := c.metadata.Put(ctx, key, string(encoded)); err != nil {
		observability.Error(ctx, err)
		return -1, EInternalError
	}

	c.pools.RwMutex.Lock()
	c.pools.pools[pid] = pool
	c.lastSeenPoolId = int32(pid)
	for pgid := range pool.PoolPgMap.PgMap {
		if _, exists := c.pgTasks[pgTaskKey{PoolID(pool.Poolid), pgid}]; !exists {
			c.pgTasks[pgTaskKey{PoolID(pool.Poolid), pgid}] = NewQueue()
		}
	}
	c.pools.RwMutex.Unlock()

	observability.Info(ctx, "successfully put to ectd for newly created pool", pid)
	return int32(pid), nil
}

func (c *Cluster) getPgOsdOutNum(ctx context.Context, osdList []int, pgSize int) int {
	var outNum int = 0

	c.osds.RwMutex.RLock()
	for _, id := range osdList {
		osdInfo, ok := c.osds.Osdinfo[OSDID(id)]
		if ok == true {
			if !osdInfo.IsIn {
				outNum++
			}
		}
	}
	c.osds.RwMutex.RUnlock()
	return outNum
}

// clonePool copies the PG map for a candidate update. Member slices are immutable.
func clonePool(pool *PoolConfig) *PoolConfig {
	next := &PoolConfig{
		Mode: pool.Mode, Poolid: pool.Poolid, Name: pool.Name,
		Replication: pool.Replication,
		PGSize:      pool.PGSize, PGCount: pool.PGCount, FailureDomain: pool.FailureDomain, Root: pool.Root,
		PoolPgMap: PoolPGsConfig{Version: pool.PoolPgMap.Version, PgMap: make(map[string]PGConfig, len(pool.PoolPgMap.PgMap))},
	}
	for id, pg := range pool.PoolPgMap.PgMap {
		next.PoolPgMap.PgMap[id] = pg
	}
	return next
}

// commitPool is called with mutation held. A failed commit leaves the
// published Pool and its PG versions unchanged.
func (c *Cluster) commitPool(ctx context.Context, pool *PoolConfig) error {
	c.pools.RwMutex.RLock()
	previous := c.pools.pools[PoolID(pool.Poolid)]
	c.pools.RwMutex.RUnlock()
	if err := validateFixedPlacement(previous, pool); err != nil {
		return err
	}
	if previous == nil && pool.Mode == msg.PoolMode_IMMUTABLE {
		for id, pg := range pool.PoolPgMap.PgMap {
			if pg.PlacementEpoch > initialPlacementEpoch || pg.ImmutableTransition != nil {
				return fmt.Errorf("immutable pool %d PG %s: new placement must start at the initial epoch", pool.Poolid, id)
			}
		}
	}
	return c.persistPool(ctx, pool)
}

func (c *Cluster) persistPool(ctx context.Context, pool *PoolConfig) error {
	data, err := json.Marshal(pool)
	if err == nil {
		err = c.metadata.Put(ctx, fmt.Sprintf("%s%d", ConfigPoolsKeyPrefix, pool.Poolid), string(data))
	}
	if err != nil {
		observability.Error(ctx, "persist Pool: ", err)
		return err
	}
	c.pools.RwMutex.Lock()
	c.pools.pools[PoolID(pool.Poolid)] = pool
	c.pools.RwMutex.Unlock()
	return nil
}

func validateFixedPlacement(previous, next *PoolConfig) error {
	if previous != nil && previous.Mode != next.Mode {
		return fmt.Errorf("pool %d: cannot change pool mode", next.Poolid)
	}
	if next.Mode != msg.PoolMode_IMMUTABLE {
		for _, pg := range next.PoolPgMap.PgMap {
			if pg.ImmutableTransition != nil {
				return fmt.Errorf("mutable pool %d: unexpected immutable transition", next.Poolid)
			}
		}
		return nil
	}
	if previous != nil && len(previous.PoolPgMap.PgMap) != len(next.PoolPgMap.PgMap) {
		return fmt.Errorf("immutable pool %d: cannot add or remove PGs", next.Poolid)
	}
	for id, pg := range next.PoolPgMap.PgMap {
		if err := pg.validateImmutableTransition(next.PGSize); err != nil {
			return fmt.Errorf("immutable pool %d PG %s: %w", next.Poolid, id, err)
		}
		if pg.PlacementEpoch > initialPlacementEpoch && (len(pg.OsdList) != next.PGSize || !validImmutableMembers(pg.OsdList)) {
			return fmt.Errorf("immutable pool %d PG %s: invalid migrated placement", next.Poolid, id)
		}
		if pg.PgInState(PgRemapped) || len(pg.NewOsdList) != 0 || pg.ConfirmedMembershipIndex != 0 {
			return fmt.Errorf("immutable pool %d PG %s: cannot use a Mutable remap", next.Poolid, id)
		}
		if previous == nil {
			continue
		}
		old, exists := previous.PoolPgMap.PgMap[id]
		if !exists || old.CoreIndex != pg.CoreIndex || !sameOrderedMembers(old.OsdList, pg.OsdList) {
			return fmt.Errorf("immutable pool %d PG %s: cannot change ordered placement", next.Poolid, id)
		}
		if publishedPlacementEpoch(next.Mode, old.PlacementEpoch) != publishedPlacementEpoch(next.Mode, pg.PlacementEpoch) {
			return fmt.Errorf("immutable pool %d PG %s: epoch change requires migration publication", next.Poolid, id)
		}
		if err := validateImmutableTransitionAdvance(old.ImmutableTransition, pg.ImmutableTransition); err != nil {
			return fmt.Errorf("immutable pool %d PG %s: %w", next.Poolid, id, err)
		}
	}
	return nil
}

const initialPlacementEpoch uint64 = 1

func publishedPlacementEpoch(mode msg.PoolMode, epoch uint64) uint64 {
	if mode == msg.PoolMode_IMMUTABLE && epoch == 0 {
		return initialPlacementEpoch
	}
	return epoch
}

func sameOrderedMembers(first, second []int) bool {
	if len(first) != len(second) {
		return false
	}
	for slot, member := range first {
		if member != second[slot] {
			return false
		}
	}
	return true
}

func (c *Cluster) ObservePGLeader(ctx context.Context, id int32, report *msg.OSDObservedPG) error {
	if report.GetLeaderId() != id || report.GetTerm() == 0 {
		return nil
	}
	members := make([]int, 0, len(report.GetMembers()))
	leaderIsMember := false
	for _, member := range report.GetMembers() {
		members = append(members, int(member))
		leaderIsMember = leaderIsMember || member == id
	}
	if !leaderIsMember {
		return nil
	}
	poolId, pgId := report.GetPoolId(), report.GetPgId()
	c.mutation.Lock()
	defer c.mutation.Unlock()

	pgIdStr := strconv.FormatUint(pgId, 10)
	c.pools.RwMutex.RLock()
	poolConf, ok := c.pools.pools[PoolID(poolId)]
	if ok {
		poolConf = clonePool(poolConf)
		c.pools.RwMutex.RUnlock()
		if poolConf.Mode == msg.PoolMode_IMMUTABLE {
			return fmt.Errorf("immutable PGs do not elect leaders")
		}

		if pgConf, gok := poolConf.PoolPgMap.PgMap[pgIdStr]; gok {
			if report.GetTerm() <= pgConf.ObservedLeaderTerm ||
				report.GetShardId() != pgConf.CoreIndex ||
				!Compare_arry(pgConf.OsdList, members) {
				return nil
			}
			pgConf.ObservedLeaderTerm = report.GetTerm()
			pgConf.ObservedLeaderID = report.GetLeaderId()
			creating := pgConf.PgInState(PgCreating)
			if creating {
				if pgConf.PgInState(PgUndersize) || pgConf.PgInState(PgDown) {
					pgConf.UnsetPgState(PgCreating)
				} else {
					pgConf.SetPgState(PgActive)
				}
				pgConf.Version++
				observability.Info(ctx, "pg", poolId, ".", pgId, " in PgCreating.")
			}
			poolConf.PoolPgMap.Version++
			poolConf.PoolPgMap.PgMap[pgIdStr] = pgConf
			if err := c.commitPool(ctx, poolConf); err != nil {
				return err
			}

			if creating {
				c.ProcessPgTask(ctx, PoolID(poolId), pgIdStr)
			}
		} else {
			observability.Info(ctx, "not find pg ", poolId, ".", pgId)
			return fmt.Errorf("not find pool %d.%d", poolId, pgId)
		}

	} else {
		c.pools.RwMutex.RUnlock()
		observability.Info(ctx, "not find pool ", poolId)
		return fmt.Errorf("not find pool %d", poolId)
	}

	return nil
}

func (c *Cluster) ObservePGMembership(ctx context.Context, reporter int32, proof *msg.OSDObservedPG) error {
	if proof.GetCommittedMembershipIndex() == 0 || len(proof.GetCommittedMembers()) == 0 {
		return nil
	}
	members := make([]int, 0, len(proof.GetCommittedMembers()))
	seen := make(map[int32]bool, len(proof.GetCommittedMembers()))
	for _, member := range proof.GetCommittedMembers() {
		if seen[member] {
			return fmt.Errorf("duplicate member %d in PG configuration", member)
		}
		seen[member] = true
		members = append(members, int(member))
	}
	poolId, pgId := proof.GetPoolId(), proof.GetPgId()
	c.mutation.Lock()
	defer c.mutation.Unlock()
	pgIdStr := strconv.FormatUint(pgId, 10)

	c.pools.RwMutex.RLock()
	poolConf, ok := c.pools.pools[PoolID(poolId)]
	if ok {
		poolConf = clonePool(poolConf)
		c.pools.RwMutex.RUnlock()

		if poolConf.Mode == msg.PoolMode_IMMUTABLE {
			return fmt.Errorf("immutable PG membership changes are not supported")
		}
		if pgConf, gok := poolConf.PoolPgMap.PgMap[pgIdStr]; gok {
			reporterAssigned := false
			for _, id := range pgConf.OsdList {
				reporterAssigned = reporterAssigned || id == int(reporter)
			}
			for _, id := range pgConf.NewOsdList {
				reporterAssigned = reporterAssigned || id == int(reporter)
			}
			if !reporterAssigned || !pgConf.PgInState(PgRemapped) ||
				proof.GetShardId() != pgConf.CoreIndex ||
				proof.GetCommittedMembershipIndex() <= pgConf.ConfirmedMembershipIndex ||
				!Compare_arry(pgConf.NewOsdList, members) {
				return nil
			}
			pgConf.ConfirmedMembershipIndex = proof.GetCommittedMembershipIndex()

			observability.Info(ctx, "Finalize pg member change, pg", poolId, ".", pgId,
				" old members ", pgConf.OsdList, " new members ", members,
				" remapped ", pgConf.PgInState(PgRemapped))

			pgConf.UnsetPgState(PgCreating)
			pgConf.UnsetPgState(PgActive)
			pgConf.UnsetPgState(PgUndersize)
			pgConf.UnsetPgState(PgDown)
			pgConf.UnsetPgState(PgRemapped)

			state := c.CheckPgState(ctx, members, poolConf.PGSize)
			if state == 0 {
				pgConf.SetPgState(PgActive)
			} else if state == PgUndersize {
				pgConf.SetPgState(PgUndersize)
			} else if state == PgDown {
				pgConf.SetPgState(PgDown)
			}

			pgConf.Version++
			pgConf.OsdList = append([]int{}, members...)
			pgConf.NewOsdList = pgConf.NewOsdList[:0]
			if pgConf.NewCoreIndex != math.MaxUint32 {
				pgConf.CoreIndex = pgConf.NewCoreIndex
			}
			pgConf.NewCoreIndex = math.MaxUint32
			poolConf.PoolPgMap.PgMap[pgIdStr] = pgConf
			poolConf.PoolPgMap.Version++
			if err := c.commitPool(ctx, poolConf); err != nil {
				return err
			}
			c.ProcessPgTask(ctx, PoolID(poolId), pgIdStr)
		} else {
			return fmt.Errorf("not find pool %d.%d", poolId, pgId)
		}

	} else {
		c.pools.RwMutex.RUnlock()
		observability.Info(ctx, "not find pool ", poolId)
		return fmt.Errorf("not find pool %d", poolId)
	}

	return nil
}

func (c *Cluster) ProcessListPoolsMessage(ctx context.Context) ([]*msg.Poolinfo, error) {
	finish := observability.TrackContextStage(ctx, "pool_query")
	defer finish(nil)
	pis := make([]*msg.Poolinfo, 0)

	var pool_array []PoolID
	c.pools.RwMutex.RLock()
	if len(c.pools.pools) == 0 {
		c.pools.RwMutex.RUnlock()
		return nil, nil
	}
	for poolID := range c.pools.pools {
		pool_array = append(pool_array, poolID)
	}
	c.pools.RwMutex.RUnlock()

	for _, poolID := range pool_array {
		c.pools.RwMutex.RLock()
		pool, ok := c.pools.pools[poolID]
		if !ok {
			c.pools.RwMutex.RUnlock()
			continue
		}
		pool.RwMutex.RLock()
		c.pools.RwMutex.RUnlock()

		pi := &msg.Poolinfo{}
		pi.Failuredomain = pool.FailureDomain
		pi.Name = pool.Name
		pi.Pgcount = int32(pool.PGCount)
		pi.Root = pool.Root
		pi.Pgsize = int32(pool.PGSize)
		pi.Poolid = int32(pool.Poolid)
		pi.Mode = pool.Mode
		pi.Replication = pool.Replication
		pis = append(pis, pi)
		pool.RwMutex.RUnlock()
	}

	return pis, nil
}

func (c *Cluster) ProcessGetPgMapMessage(ctx context.Context, pvs map[int32]int64, discoverNewPools bool) (*msg.GetPgMapResponse, error) {
	finish := observability.TrackContextStage(ctx, "pg_query")
	defer finish(nil)
	observability.Info(ctx, "ProcessGetPgMapMessage", pvs)

	var pool_array []PoolID
	c.pools.RwMutex.RLock()
	if len(c.pools.pools) == 0 {
		observability.Info(ctx, "no pool created yet")
		c.pools.RwMutex.RUnlock()
		return nil, fmt.Errorf("no pool created yet")
	}
	for poolID := range c.pools.pools {
		pool_array = append(pool_array, poolID)
	}
	c.pools.RwMutex.RUnlock()

	gpmr := &msg.GetPgMapResponse{
		Errorcode:          make(map[int32]msg.GetPgMapErrorCode),
		PoolidPgmapversion: make(map[int32]int64),
		Pgs:                make(map[int32]*msg.PGInfos),
		Pools:              make(map[int32]string),
	}

	addAll := false

	//if user don't specify poolid, we will give it all pools because on start, they don't know anything
	if len(pvs) == 0 {
		addAll = true
	}
	//we return whole map
	for _, pid := range pool_array {
		c.pools.RwMutex.RLock()
		ppc, ok := c.pools.pools[pid]
		if !ok {
			c.pools.RwMutex.RUnlock()
			continue
		}
		ppc.RwMutex.RLock()
		c.pools.RwMutex.RUnlock()

		observability.Info(ctx, pid, *ppc)
		_, known := pvs[int32(pid)]
		if addAll || (discoverNewPools && !known) {
			observability.Info(ctx, "add all")
			pginfos := &msg.PGInfos{
				Pi:          make([]*msg.PGInfo, 0),
				Replication: ppc.Replication,
			}
			gpmr.Pools[int32(pid)] = ppc.Name
			for pgid, pc := range ppc.PoolPgMap.PgMap {
				pgidToi, _ := strconv.Atoi(pgid)
				var osdlist []int32
				var newOsdlist []int32
				for _, oid := range pc.OsdList {
					osdlist = append(osdlist, int32(oid))
				}
				for _, oid := range pc.NewOsdList {
					newOsdlist = append(newOsdlist, int32(oid))
				}
				pi := &msg.PGInfo{
					Mode:                     ppc.Mode,
					Pgid:                     int32(pgidToi),
					Version:                  pc.Version,
					PlacementEpoch:           publishedPlacementEpoch(ppc.Mode, pc.PlacementEpoch),
					State:                    int32(pc.PgState),
					Coreindex:                pc.CoreIndex,
					ConfirmedMembershipIndex: pc.ConfirmedMembershipIndex,
					ObservedLeaderId:         pc.ObservedLeaderID,
					ObservedLeaderTerm:       pc.ObservedLeaderTerm,
					Osdid:                    osdlist,
					Newcoreindex:             pc.NewCoreIndex,
					Newosdid:                 newOsdlist,
				}
				pginfos.Pi = append(pginfos.Pi, pi)
				gpmr.Pgs[int32(pid)] = pginfos
				gpmr.Errorcode[int32(pid)] = msg.GetPgMapErrorCode_pgMapGetOk
				gpmr.PoolidPgmapversion[int32(pid)] = ppc.PoolPgMap.Version
			}
		} else {
			observability.Info(ctx, "user specified pools")
			clientVersion, ok := pvs[int32(pid)]
			if !ok {
				ppc.RwMutex.RUnlock()
				continue
			}
			if clientVersion > ppc.PoolPgMap.Version {
				gpmr.Errorcode[int32(pid)] = msg.GetPgMapErrorCode_pgMapclientVersionHigher
				gpmr.PoolidPgmapversion[int32(pid)] = ppc.PoolPgMap.Version
				ppc.RwMutex.RUnlock()
				continue
			}
			if clientVersion == ppc.PoolPgMap.Version {
				gpmr.Errorcode[int32(pid)] = msg.GetPgMapErrorCode_PgMapSameVersion
				gpmr.PoolidPgmapversion[int32(pid)] = ppc.PoolPgMap.Version
				gpmr.Pools[int32(pid)] = ppc.Name
				ppc.RwMutex.RUnlock()
				continue
			}

			pginfos := &msg.PGInfos{
				Pi:          make([]*msg.PGInfo, 0),
				Replication: ppc.Replication,
			}
			gpmr.Pools[int32(pid)] = ppc.Name
			for pgid, pc := range ppc.PoolPgMap.PgMap {
				pgidToi, _ := strconv.Atoi(pgid)
				var osdlist []int32
				var newOsdlist []int32
				for _, oid := range pc.OsdList {
					osdlist = append(osdlist, int32(oid))
				}
				for _, oid := range pc.NewOsdList {
					newOsdlist = append(newOsdlist, int32(oid))
				}
				pi := &msg.PGInfo{
					Mode:                     ppc.Mode,
					Pgid:                     int32(pgidToi),
					Version:                  pc.Version,
					PlacementEpoch:           publishedPlacementEpoch(ppc.Mode, pc.PlacementEpoch),
					State:                    int32(pc.PgState),
					Coreindex:                pc.CoreIndex,
					ConfirmedMembershipIndex: pc.ConfirmedMembershipIndex,
					ObservedLeaderId:         pc.ObservedLeaderID,
					ObservedLeaderTerm:       pc.ObservedLeaderTerm,
					Osdid:                    osdlist,
					Newcoreindex:             pc.NewCoreIndex,
					Newosdid:                 newOsdlist,
				}
				pginfos.Pi = append(pginfos.Pi, pi)
			}
			gpmr.Pgs[int32(pid)] = pginfos
			gpmr.Errorcode[int32(pid)] = msg.GetPgMapErrorCode_pgMapGetOk
			gpmr.PoolidPgmapversion[int32(pid)] = ppc.PoolPgMap.Version
		}
		ppc.RwMutex.RUnlock()
	}
	observability.Info(ctx, "ProcessGetPgMapMessage done, got pools: ", len(gpmr.PoolidPgmapversion), gpmr)

	return gpmr, nil
}

func (c *Cluster) ProcessDeletePoolMessage(ctx context.Context, name string) error {
	c.mutation.Lock()
	defer c.mutation.Unlock()

	var pool *PoolConfig
	c.pools.RwMutex.RLock()
	for _, candidate := range c.pools.pools {
		if candidate.Name == name {
			pool = candidate
			break
		}
	}
	c.pools.RwMutex.RUnlock()
	if pool == nil {
		return EPoolNotExist
	}
	if pool.Mode == msg.PoolMode_IMMUTABLE {
		return fmt.Errorf("immutable pool deletion is not supported before replica-retirement barriers are implemented")
	}
	pid := pool.Poolid
	key := fmt.Sprintf("%s%d", ConfigPoolsKeyPrefix, pid)
	if err := c.metadata.Delete(ctx, key); err != nil {
		observability.Error(ctx, err)
		return EInternalError
	}
	c.pools.RwMutex.Lock()
	delete(c.pools.pools, PoolID(pid))
	for pgID := range pool.PoolPgMap.PgMap {
		delete(c.pgTasks, pgTaskKey{PoolID(pid), pgID})
	}
	c.pools.RwMutex.Unlock()

	observability.Info(ctx, "successfully deleted pool from etcd", pid)
	return nil
}

func (c *Cluster) PushPgTask(poolID PoolID, pgId string, osdid int, stateSwitch STATESWITCH) {
	queue := c.pgTasks[pgTaskKey{poolID, pgId}]
	queue.Enqueue(pgTask{osdid: int(osdid), stateSwitch: stateSwitch})
}

func (c *Cluster) ProcessPgTask(ctx context.Context, poolID PoolID, pgId string) {
	if queue, ok := c.pgTasks[pgTaskKey{poolID, pgId}]; ok {
		queueSize := queue.Size()
		for i := 0; i < queueSize; i++ {
			item := queue.Dequeue()
			if task, ok := item.(pgTask); ok {
				observability.Info(ctx, "process pg task for pg ", pgId, " : osd ", task.osdid, " state ", task.stateSwitch)
				c.CheckPgs(ctx, task.osdid, task.stateSwitch)
			}
		}
	}
}

func (c *Cluster) printAllPool(ctx context.Context) {
	var pool_array []PoolID
	c.pools.RwMutex.RLock()
	for poolID := range c.pools.pools {
		pool_array = append(pool_array, poolID)
	}
	c.pools.RwMutex.RUnlock()

	for _, poolId := range pool_array {
		c.pools.RwMutex.RLock()
		pool, ok := c.pools.pools[poolId]
		if !ok {
			c.pools.RwMutex.RUnlock()
			continue
		}
		pool.RwMutex.RLock()
		c.pools.RwMutex.RUnlock()

		observability.Warn(ctx, "---- pool ", poolId, " PGSize ", pool.PGSize, " Version ", pool.PoolPgMap.Version)
		for pgId, pg := range pool.PoolPgMap.PgMap {
			observability.Warn(ctx, "pg ", pgId, " Version ", pg.Version, " PgState ", pg.PgState)
		}
		pool.RwMutex.RUnlock()
	}
}

func generatePgOsdInfoRsp(ppc *PoolConfig, gpo *msg.GetPgOsdInfoResponse) {
	pgOsdInfos := &msg.PgOsdInfos{
		Pgs: make([]*msg.PgOsdInfo, 0),
	}

	for pgid, pc := range ppc.PoolPgMap.PgMap {
		pgidToi, _ := strconv.Atoi(pgid)
		var osdlist []int32

		for _, oid := range pc.OsdList {
			osdlist = append(osdlist, int32(oid))
		}
		poi := &msg.PgOsdInfo{
			Pgid:      int32(pgidToi),
			Coreindex: pc.CoreIndex,
			Osdid:     osdlist,
		}
		pgOsdInfos.Pgs = append(pgOsdInfos.Pgs, poi)
	}
	gpo.Pools[int32(ppc.Poolid)] = pgOsdInfos
}

func (c *Cluster) ProcessGetPgOsdInfoMessage(ctx context.Context, poolIds []int32) (*msg.GetPgOsdInfoResponse, error) {
	finish := observability.TrackContextStage(ctx, "pg_query")
	defer finish(nil)
	var pool_array []PoolID
	c.pools.RwMutex.RLock()
	if len(c.pools.pools) == 0 {
		c.pools.RwMutex.RUnlock()
		observability.Info(ctx, "no pool created yet")
		return nil, fmt.Errorf("no pool created yet")
	}
	for poolID := range c.pools.pools {
		pool_array = append(pool_array, poolID)
	}
	c.pools.RwMutex.RUnlock()

	gpo := &msg.GetPgOsdInfoResponse{
		Pools: make(map[int32]*msg.PgOsdInfos),
	}

	if len(poolIds) == 0 {
		for _, poolId := range pool_array {
			c.pools.RwMutex.RLock()
			ppc, ok := c.pools.pools[poolId]
			if !ok {
				c.pools.RwMutex.RUnlock()
				continue
			}
			ppc.RwMutex.RLock()
			c.pools.RwMutex.RUnlock()
			generatePgOsdInfoRsp(ppc, gpo)
			ppc.RwMutex.RUnlock()
		}
	} else {
		for _, poolid := range poolIds {
			c.pools.RwMutex.RLock()
			ppc, ok := c.pools.pools[PoolID(poolid)]
			if !ok {
				c.pools.RwMutex.RUnlock()
				continue
			}
			ppc.RwMutex.RLock()
			c.pools.RwMutex.RUnlock()

			generatePgOsdInfoRsp(c.pools.pools[PoolID(poolid)], gpo)
			ppc.RwMutex.RUnlock()
		}
	}
	observability.Info(ctx, "ProcessGetPgOsdInfoMessage done")
	return gpo, nil
}

func (c *Cluster) GetPoolIDByName(poolName string) (int32, bool) {
	c.pools.RwMutex.RLock()
	defer c.pools.RwMutex.RUnlock()
	for poolID, pool := range c.pools.pools {
		if pool != nil && pool.Name == poolName {
			return int32(poolID), true
		}
	}
	return 0, false
}

func (c *Cluster) GetPoolPGMapVersion(poolID int32) (int64, bool) {
	c.pools.RwMutex.RLock()
	defer c.pools.RwMutex.RUnlock()
	pool, ok := c.pools.pools[PoolID(poolID)]
	if !ok || pool == nil {
		return 0, false
	}
	pool.RwMutex.RLock()
	defer pool.RwMutex.RUnlock()
	return pool.PoolPgMap.Version, true
}
