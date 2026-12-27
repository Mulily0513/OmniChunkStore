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
	"math"
	"monitor/observability"
	"monitor/placement"
	msg "monitor/transport/protocol/generated"
	"strconv"
)

func (c *Cluster) CreatePgs(ctx context.Context, pool *PoolConfig, coreNum uint32) (*map[string]PGConfig, error) {
	if pool == nil {
		observability.Warn(ctx, "pool nil!")
		return nil, EPoolNotInstance
	}

	osdTreeMap, osdNodeMap, terr := c.GetOSDTree(ctx, false, true)
	if terr != nil {
		observability.Error(ctx, "GetOSDTree failed!")
		return nil, EOsdTreeNotExist
	}

	pgSize := getEffectivePGSize(pool.PGSize, GetFailureDomainNum(osdTreeMap, pool.FailureDomain))

	observability.Info(ctx, "osdNodeMap size:", len(*osdNodeMap), ", PGSize:", pgSize)
	if pool.Mode == msg.PoolMode_IMMUTABLE && pgSize != pool.PGSize {
		return nil, ENoEnoughOsd
	}
	if len(*osdNodeMap) < (pgSize/2+1) || pgSize == 0 {
		observability.Error(ctx, "Too few osd nodes.")
		return nil, ENoEnoughOsd
	}

	tree := flattenTree(ctx, osdTreeMap, osdNodeMap, pool.FailureDomain, pool.Root)
	if len(tree) < pgSize {
		return nil, EFailureDomainNeedNotSatisfied
	}
	domains := make([][]placement.OSD, 0, len(tree))
	for _, domain := range tree {
		members := make([]placement.OSD, 0, len(domain.members))
		for _, node := range domain.members {
			members = append(members, placement.OSD{ID: int(node.id), ShardCount: node.shards})
		}
		domains = append(domains, members)
	}
	layout, err := placement.Initial(ctx, domains, pool.PGCount, pgSize, coreNum)
	if err != nil {
		observability.Error(ctx, err, "create pg failed.")
		return nil, EPgDistributionError
	}
	pgs := make(map[string]PGConfig, len(layout))
	for id, entry := range layout {
		pg := PGConfig{Version: 1, CoreIndex: entry.Shard, NewCoreIndex: math.MaxUint32, OsdList: entry.OSDs}
		pg.SetPgState(PgCreating)
		if pool.Mode == msg.PoolMode_IMMUTABLE {
			pg.PlacementEpoch = initialPlacementEpoch
			if len(entry.OSDs) != pool.PGSize {
				return nil, ENoEnoughOsd
			}
			pg.PgState = c.pgHealth(entry.OSDs, pool.PGSize, true, pool.readQuorum())
		} else if state := c.CheckPgState(ctx, entry.OSDs, pool.PGSize); state == PgUndersize || state == PgDown {
			pg.SetPgState(state)
		}
		pgs[strconv.Itoa(id)] = pg
	}
	return &pgs, nil
}

// pg的成员列表osdList，osdid表示的osd由down变为up，是否可以触发pg remap
func (c *Cluster) shouldChange(ctx context.Context, osdList []int, pgSize int, osdid int) bool {
	var downNum int
	var outNum int
	var downOutNum int

	osdIsDownOut := false
	c.osds.RwMutex.RLock()
	for _, id := range osdList {
		osdInfo, ok := c.osds.Osdinfo[OSDID(id)]
		if ok == true {
			isDown := false
			if !osdInfo.IsUp {
				downNum++
				isDown = true
			}
			if !osdInfo.IsIn {
				outNum++
				if isDown {
					downOutNum++
					if osdid == id {
						osdIsDownOut = true
					}
				}
			}
		}
	}
	c.osds.RwMutex.RUnlock()

	if downNum >= 1 && downNum*2 < pgSize && (downNum+1)*2 >= pgSize {
		//由于一个osd由down变up导致此pg从down变为undersize
		if outNum >= 1 {
			if outNum == 1 && osdIsDownOut {
				//唯一的处于out状态的osd变为in
				return false
			}
			return true
		}
	}
	return false
}

func (c *Cluster) rebalancePool(ctx context.Context, osdTreeMap *map[Level]*map[string]*BucketTreeNode, osdNodeMap *map[string]OSDTreeNode, pool *PoolConfig) bool {
	targetSize := getEffectivePGSize(pool.PGSize, GetFailureDomainNum(osdTreeMap, pool.FailureDomain))
	domains := placementDomains(flattenTree(ctx, osdTreeMap, osdNodeMap, pool.FailureDomain, pool.Root))
	layout := make(map[string]placement.RebalancePG, len(pool.PoolPgMap.PgMap))
	for id, pg := range pool.PoolPgMap.PgMap {
		canAdd := !pg.PgInState(PgRemapped) && !pg.PgInState(PgDown)
		layout[id] = placement.RebalancePG{OsdList: pg.OsdList, CanAdd: canAdd,
			Transferable: canAdd && !pg.PgInState(PgCreating) && !pg.PgInState(PgUndersize)}
	}
	targets := placement.Rebalance(domains, targetSize, layout)
	for id, target := range targets {
		pg := pool.PoolPgMap.PgMap[id]
		pg.Version++
		pg.SetPgState(PgRemapped)
		if len(target) == pool.PGSize && len(target) > len(pg.OsdList) {
			pg.UnsetPgState(PgUndersize)
		}
		pg.NewOsdList, pg.NewCoreIndex = target, pg.CoreIndex
		pool.PoolPgMap.PgMap[id] = pg
	}
	if len(targets) > 0 {
		pool.PoolPgMap.Version++
	}
	return len(targets) != 0
}

func (c *Cluster) Reblance(ctx context.Context) {
	if c.pools.pools == nil {
		observability.Info(ctx, "AllPoolsConfig nil!")
		return
	}

	osdTreeMap, osdNodeMap, terr := c.GetOSDTree(ctx, true, true)
	if terr != nil {
		observability.Error(ctx, "GetOSDTree failed!")
		return
	}

	if len(*osdNodeMap) == 0 {
		return
	}

	var pool_array []PoolID
	c.pools.RwMutex.RLock()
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
		pool = clonePool(pool)
		c.pools.RwMutex.RUnlock()

		if pool.PoolPgMap.PgMap == nil {
			continue
		}

		if pool.Mode == msg.PoolMode_IMMUTABLE {
			continue // V1 retains its original replica set and shard.
		}
		isRemap := c.rebalancePool(ctx, osdTreeMap, osdNodeMap, pool)
		if isRemap {
			if err := c.commitPool(ctx, pool); err != nil {
				return
			}
		}
	}
}

func (c *Cluster) CheckPgs(ctx context.Context, osdid int, stateSwitch STATESWITCH) {
	var osdTreeMap *map[Level]*map[string]*BucketTreeNode
	var osdNodeMap *map[string]OSDTreeNode
	if stateSwitch == InToOut || stateSwitch == DownToUp {
		var err error
		osdTreeMap, osdNodeMap, err = c.GetOSDTree(ctx, true, true)
		if err != nil {
			observability.Error(ctx, "GetOSDTree failed: ", err)
		}
	}

	var pool_array []PoolID
	c.pools.RwMutex.RLock()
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
		pool = clonePool(pool)
		c.pools.RwMutex.RUnlock()

		immutable := pool.Mode == msg.PoolMode_IMMUTABLE
		if pool.PoolPgMap.PgMap == nil || (!immutable && stateSwitch == OutToIn) {
			continue
		}

		observability.Info(ctx, "check pool", poolID, ":", pool.Name)
		pgSize := pool.PGSize
		oldPGs := pool.PoolPgMap.PgMap
		isRemap := false
		isPgStateChange := false

		for pgID, pg := range oldPGs {
			affected := listContain(pg.OsdList, osdid) || (!immutable && pg.PgInState(PgRemapped) && listContain(pg.NewOsdList, osdid))
			if !affected && !(stateSwitch == OutToIn && osdid == 0) {
				continue
			}
			version := pg.Version
			if !immutable && osdTreeMap != nil {
				down, creating := pg.PgInState(PgDown), pg.PgInState(PgCreating)
				switch {
				case pg.PgInState(PgRemapped) || (creating && !down):
					if !down && stateSwitch == InToOut {
						c.PushPgTask(poolID, pgID, osdid, stateSwitch)
					}
				case creating && stateSwitch == InToOut,
					!creating && (!down || stateSwitch == DownToUp && c.shouldChange(ctx, pg.OsdList, pgSize, osdid)):
					if next, ok := c.redistributionPg(ctx, osdTreeMap, osdNodeMap, poolID, pgID); ok {
						if creating {
							next.SetPgState(PgCreating)
						}
						pg = *next
						isRemap = true
					}
				}
			}
			if c.reconcilePgHealth(&pg, pgSize, immutable, pool.readQuorum()) {
				if pg.Version == version {
					pg.Version++
				}
				isPgStateChange = true
				observability.Info(ctx, "pg ", poolID, ".", pgID, " pgstate ", pg.PgState)
			}
			oldPGs[pgID] = pg
		}
		if isRemap || isPgStateChange {
			pool.PoolPgMap.Version++
			if err := c.commitPool(ctx, pool); err != nil {
				return
			}
		}
	}
}

func (c *Cluster) redistributionPg(ctx context.Context,
	osdTreeMap *map[Level]*map[string]*BucketTreeNode,
	osdNodeMap *map[string]OSDTreeNode,
	poolId PoolID, pgId string) (*PGConfig, bool) {
	oldOsdList := c.pools.pools[poolId].PoolPgMap.PgMap[pgId].OsdList
	var newOsdList []int

	c.osds.RwMutex.RLock()
	for _, id := range oldOsdList {
		osdInfo, ok := c.osds.Osdinfo[OSDID(id)]
		if ok == true {
			if osdInfo.IsIn {
				newOsdList = append(newOsdList, id)
			}
		}
	}
	c.osds.RwMutex.RUnlock()

	pool := c.pools.pools[poolId]
	targetSize := getEffectivePGSize(pool.PGSize, GetFailureDomainNum(osdTreeMap, pool.FailureDomain))
	addNum := targetSize - len(newOsdList)
	observability.Info(ctx, "pg: ", poolId, ".", pgId, " PGSize: ", targetSize, " osdList: ", oldOsdList, " newOsdList: ", newOsdList,
		" addNum: ", addNum)
	if addNum <= 0 {
		return nil, false
	}

	domains := placementDomains(flattenTree(ctx, osdTreeMap, osdNodeMap, pool.FailureDomain, pool.Root))
	addOsdList := placement.RemapTargets(domains, c.getPgNumPerOsd(), newOsdList, addNum)
	observability.Info(ctx, "pg: ", poolId, ".", pgId, " addOsdList: ", addOsdList)
	if len(addOsdList) == 0 {
		return nil, false
	}
	newOsdList = append(newOsdList, addOsdList...)
	pgConfig := c.pools.pools[poolId].PoolPgMap.PgMap[pgId]
	pgConfig.Version++
	pgConfig.SetPgState(PgRemapped)
	pgConfig.NewOsdList = newOsdList
	pgConfig.NewCoreIndex = pgConfig.CoreIndex
	observability.Info(ctx, "pg: ", poolId, ".", pgId, " Version: ", pgConfig.Version, " PgState: ", pgConfig.PgState,
		" OsdList: ", pgConfig.OsdList, " NewOsdList: ", pgConfig.NewOsdList)
	return &pgConfig, true
}

func (c *Cluster) getPgNumPerOsd() map[int]int32 {
	pgNumPerOsd := make(map[int]int32)
	for _, pool := range c.pools.pools {
		for _, pg := range pool.PoolPgMap.PgMap {
			for _, osdId := range pg.OsdList {
				pgNumPerOsd[osdId]++
			}
		}
	}
	return pgNumPerOsd
}

func listContain(list []int, value int) bool {
	for _, val := range list {
		if val == value {
			return true
		}
	}
	return false
}

func getEffectivePGSize(pgSize, domainNum int) int {
	if domainNum*2 < pgSize {
		return 0
	}
	if pgSize < domainNum {
		return pgSize
	}
	return domainNum
}

func Compare_arry(arr1 []int, arr2 []int) bool {
	mp1 := make(map[int]int)

	if len(arr1) != len(arr2) {
		return false
	}

	for _, val := range arr1 {
		mp1[val] = 1
	}

	for _, val := range arr2 {
		_, ok := mp1[val]
		if ok == false {
			return false
		}
	}
	return true
}

func (c *Cluster) CheckPgState(ctx context.Context, osdList []int, pgSize int) PGSTATE {
	state := c.pgHealth(osdList, pgSize, false, 0)
	if state == PgActive {
		return 0
	}
	return state
}

func (pool *PoolConfig) readQuorum() int {
	if ec := pool.Replication.GetErasure(); ec != nil {
		return int(ec.Data)
	}
	return 1
}

func (c *Cluster) reconcilePgHealth(pg *PGConfig, size int, immutable bool, readQuorum int) bool {
	before := pg.PgState
	state := c.pgHealth(pg.OsdList, size, immutable, readQuorum)
	if !immutable && state == PgActive && (pg.PgInState(PgCreating) || pg.PgInState(PgRemapped)) {
		pg.PgState &^= PgDown | PgUndersize
	} else {
		pg.SetPgState(state)
	}
	return pg.PgState != before
}

func (c *Cluster) pgHealth(osdList []int, pgSize int, immutable bool, readQuorum int) PGSTATE {
	var upNum int

	c.osds.RwMutex.RLock()
	for index, id := range osdList {
		if immutable && (id <= 0 || listContain(osdList[:index], id)) {
			continue
		}
		if osdInfo := c.osds.Osdinfo[OSDID(id)]; osdInfo != nil {
			if osdInfo.IsUp && (!immutable || osdInfo.IsIn) {
				upNum++
			}
		}
	}
	c.osds.RwMutex.RUnlock()

	if (immutable && upNum < readQuorum) || (!immutable && upNum <= pgSize/2) {
		return PgDown
	}
	if upNum < pgSize || (immutable && len(osdList) != pgSize) {
		return PgUndersize
	}
	return PgActive
}

func placementDomains(tree []failureDomain) [][]int {
	domains := make([][]int, 0, len(tree))
	for _, domain := range tree {
		ids := make([]int, 0, len(domain.members))
		for _, node := range domain.members {
			ids = append(ids, int(node.id))
		}
		domains = append(domains, ids)
	}
	return domains
}
