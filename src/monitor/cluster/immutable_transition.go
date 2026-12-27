package cluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"math"
	"sort"
	"strconv"

	msg "monitor/transport/protocol/generated"
)

type immutableTransition struct {
	Targets       []int  `json:"targets"`
	SealedSources []int  `json:"sealed_sources,omitempty"`
	Permit        []byte `json:"permit,omitempty"`
}

const migrationPermitSize = 32

func (pg PGConfig) validateImmutableTransition(width int) error {
	transition := pg.ImmutableTransition
	if transition == nil {
		return nil
	}
	if width <= 0 || len(pg.OsdList) != width || len(transition.Targets) != width ||
		!validImmutableMembers(pg.OsdList) || !validImmutableMembers(transition.Targets) ||
		sameOrderedMembers(pg.OsdList, transition.Targets) {
		return fmt.Errorf("invalid immutable transition membership")
	}
	last := 0
	for _, source := range transition.SealedSources {
		if source <= last || !listContain(pg.OsdList, source) {
			return fmt.Errorf("invalid immutable seal evidence")
		}
		last = source
	}
	if len(transition.Permit) != 0 && (len(transition.Permit) != migrationPermitSize ||
		len(transition.SealedSources) != width || pg.PlacementEpoch == math.MaxUint64) {
		return fmt.Errorf("migration permit requires every source to be sealed")
	}
	return nil
}

func validImmutableMembers(members []int) bool {
	seen := make(map[int]bool, len(members))
	for _, member := range members {
		if member <= 0 || member > math.MaxInt32 || seen[member] {
			return false
		}
		seen[member] = true
	}
	return true
}

func validateImmutableTransitionAdvance(old, next *immutableTransition) error {
	if old == nil {
		if next != nil && (len(next.SealedSources) != 0 || len(next.Permit) != 0) {
			return fmt.Errorf("seal evidence requires a persisted transition")
		}
		return nil
	}
	if next == nil || !sameOrderedMembers(old.Targets, next.Targets) {
		return fmt.Errorf("cannot cancel or replace a started transition")
	}
	if len(old.Permit) != 0 && !bytes.Equal(old.Permit, next.Permit) {
		return fmt.Errorf("cannot replace a durable migration permit")
	}
	for _, source := range old.SealedSources {
		if !listContain(next.SealedSources, source) {
			return fmt.Errorf("cannot discard durable seal evidence")
		}
	}
	return nil
}

func (c *Cluster) immutableTransitionPG(poolID PoolID, pgID string) (*PoolConfig, PGConfig, error) {
	c.pools.RwMutex.RLock()
	defer c.pools.RwMutex.RUnlock()
	pool := c.pools.pools[poolID]
	if pool == nil || pool.Mode != msg.PoolMode_IMMUTABLE {
		return nil, PGConfig{}, fmt.Errorf("no immutable pool %d", poolID)
	}
	pg, ok := pool.PoolPgMap.PgMap[pgID]
	if !ok {
		return nil, PGConfig{}, fmt.Errorf("no PG %d.%s", poolID, pgID)
	}
	return pool, pg, nil
}

func (c *Cluster) stageImmutableTransition(ctx context.Context, poolID PoolID, pgID uint64, epoch uint64, targets []int) error {
	c.mutation.Lock()
	defer c.mutation.Unlock()
	key := strconv.FormatUint(pgID, 10)
	pool, pg, err := c.immutableTransitionPG(poolID, key)
	if err != nil {
		return err
	}
	if epoch == math.MaxUint64 || epoch != publishedPlacementEpoch(pool.Mode, pg.PlacementEpoch) {
		return fmt.Errorf("stale source epoch %d", epoch)
	}
	if pg.ImmutableTransition != nil {
		if sameOrderedMembers(pg.ImmutableTransition.Targets, targets) {
			return nil
		}
		return fmt.Errorf("immutable transition already exists")
	}
	pg.ImmutableTransition = &immutableTransition{Targets: append([]int(nil), targets...)}
	if err := pg.validateImmutableTransition(pool.PGSize); err != nil {
		return err
	}
	if err := c.checkImmutableTransitionTopology(ctx, pool, pg); err != nil {
		return err
	}
	return c.commitImmutableTransition(ctx, pool, key, pg, true)
}

func (c *Cluster) checkImmutableTransitionTopology(ctx context.Context, pool *PoolConfig, pg PGConfig) error {
	c.osds.RwMutex.RLock()
	for _, source := range pg.OsdList {
		if node := c.osds.Osdinfo[OSDID(source)]; node == nil || !node.IsUp || pg.CoreIndex >= node.CoreNum {
			c.osds.RwMutex.RUnlock()
			return fmt.Errorf("source %d cannot durably seal shard %d", source, pg.CoreIndex)
		}
	}
	c.osds.RwMutex.RUnlock()
	tree, nodes, err := c.GetOSDTree(ctx, true, true)
	if err != nil {
		return err
	}
	if pool.Root != "" {
		found := false
		for _, level := range []Level{"host", "rack", "root"} {
			buckets := (*tree)[level]
			found = found || buckets != nil && (*buckets)[pool.Root] != nil
		}
		if !found {
			return EFailureDomainNeedNotSatisfied
		}
	}
	eligible := 0
	for _, domain := range flattenTree(ctx, tree, nodes, pool.FailureDomain, pool.Root) {
		occupied := false
		for _, node := range domain.members {
			if !listContain(pg.ImmutableTransition.Targets, int(node.id)) || pg.CoreIndex >= node.shards {
				continue
			}
			if occupied {
				return EFailureDomainNeedNotSatisfied
			}
			occupied = true
			eligible++
		}
	}
	if eligible != len(pg.ImmutableTransition.Targets) {
		return ENoEnoughOsd
	}
	return nil
}

func (c *Cluster) observeImmutableSeal(ctx context.Context, poolID PoolID, pgID uint64, reporter int, shard uint32, epoch uint64, members []int) error {
	c.mutation.Lock()
	defer c.mutation.Unlock()
	key := strconv.FormatUint(pgID, 10)
	pool, pg, err := c.immutableTransitionPG(poolID, key)
	if err != nil {
		return err
	}
	current := pg.ImmutableTransition
	if current == nil || epoch != publishedPlacementEpoch(pool.Mode, pg.PlacementEpoch) || shard != pg.CoreIndex ||
		!sameOrderedMembers(pg.OsdList, members) || !listContain(pg.OsdList, reporter) {
		return fmt.Errorf("seal does not match the persisted source layout")
	}
	alreadySealed := listContain(current.SealedSources, reporter)
	if alreadySealed && (len(current.SealedSources) != len(pg.OsdList) || len(current.Permit) != 0) {
		return nil
	}
	transition := *current
	if !alreadySealed {
		transition.SealedSources = append(append([]int(nil), current.SealedSources...), reporter)
		sort.Ints(transition.SealedSources)
	}
	ready := len(transition.SealedSources) == len(pg.OsdList) && len(transition.Permit) == 0
	if ready {
		transition.Permit = make([]byte, migrationPermitSize)
		if _, err := rand.Read(transition.Permit); err != nil {
			return fmt.Errorf("create immutable migration permit: %w", err)
		}
	}
	pg.ImmutableTransition = &transition
	return c.commitImmutableTransition(ctx, pool, key, pg, ready)
}

func (c *Cluster) ObserveImmutableSeal(ctx context.Context, reporter int32, proof *msg.OSDObservedPG) error {
	if proof.GetSealedPlacementEpoch() == 0 {
		return nil
	}
	if proof.GetMode() != msg.PoolMode_IMMUTABLE || proof.GetState() != msg.OSDObservedPGState_OSD_PG_FROZEN ||
		proof.GetPoolId() > math.MaxInt32 {
		return fmt.Errorf("invalid immutable seal observation")
	}
	members := make([]int, 0, len(proof.GetMembers()))
	for _, member := range proof.GetMembers() {
		members = append(members, int(member))
	}
	return c.observeImmutableSeal(ctx, PoolID(proof.GetPoolId()), proof.GetPgId(), int(reporter),
		proof.GetShardId(), proof.GetSealedPlacementEpoch(), members)
}

func (c *Cluster) commitImmutableTransition(ctx context.Context, pool *PoolConfig, key string, pg PGConfig, desiredChanged bool) error {
	next := clonePool(pool)
	if desiredChanged {
		pg.Version++
		next.PoolPgMap.Version++
	}
	next.PoolPgMap.PgMap[key] = pg
	return c.commitPool(ctx, next)
}
