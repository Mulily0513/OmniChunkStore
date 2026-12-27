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
	Targets        []int  `json:"targets"`
	SealedSources  []int  `json:"sealed_sources,omitempty"`
	ReadyTargets   []int  `json:"ready_targets,omitempty"`
	RetiredSources []int  `json:"retired_sources,omitempty"`
	ActiveTargets  []int  `json:"active_targets,omitempty"`
	Permit         []byte `json:"permit,omitempty"`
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
	last = 0
	for _, target := range transition.ReadyTargets {
		if len(transition.Permit) != migrationPermitSize || target <= last || !listContain(transition.Targets, target) {
			return fmt.Errorf("invalid immutable target completion evidence")
		}
		last = target
	}
	last = 0
	for _, source := range transition.RetiredSources {
		if len(transition.ReadyTargets) != width || source <= last || !listContain(pg.OsdList, source) {
			return fmt.Errorf("invalid immutable source retirement evidence")
		}
		last = source
	}
	last = 0
	for _, target := range transition.ActiveTargets {
		if len(transition.RetiredSources) != width || target <= last || !listContain(transition.Targets, target) {
			return fmt.Errorf("invalid immutable target activation evidence")
		}
		last = target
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
		if next != nil && (len(next.SealedSources) != 0 || len(next.Permit) != 0 || len(next.ReadyTargets) != 0 ||
			len(next.RetiredSources) != 0 || len(next.ActiveTargets) != 0) {
			return fmt.Errorf("migration evidence requires a persisted transition")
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
	for _, target := range old.ReadyTargets {
		if !listContain(next.ReadyTargets, target) {
			return fmt.Errorf("cannot discard durable target completion")
		}
	}
	for _, source := range old.RetiredSources {
		if !listContain(next.RetiredSources, source) {
			return fmt.Errorf("cannot discard durable source retirement")
		}
	}
	for _, target := range old.ActiveTargets {
		if !listContain(next.ActiveTargets, target) {
			return fmt.Errorf("cannot discard durable target activation")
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
	activeEpoch := publishedPlacementEpoch(pool.Mode, pg.PlacementEpoch)
	if epoch != 0 && epoch < activeEpoch {
		return nil
	}
	if current == nil || epoch != activeEpoch || shard != pg.CoreIndex ||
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

func (c *Cluster) ObserveImmutableTargetCompletion(ctx context.Context, reporter int32, proof *msg.OSDObservedPG) error {
	completion := proof.GetImmutableTargetCompletion()
	if completion == nil {
		return nil
	}
	if proof.GetMode() != msg.PoolMode_IMMUTABLE || proof.GetPoolId() > math.MaxInt32 ||
		(proof.GetState() != msg.OSDObservedPGState_OSD_PG_RECOVERED && proof.GetState() != msg.OSDObservedPGState_OSD_PG_FROZEN) {
		return fmt.Errorf("invalid immutable target observation")
	}
	c.mutation.Lock()
	defer c.mutation.Unlock()
	key := strconv.FormatUint(proof.GetPgId(), 10)
	pool, pg, err := c.immutableTransitionPG(PoolID(proof.GetPoolId()), key)
	if err != nil {
		return err
	}
	current := pg.ImmutableTransition
	epoch := publishedPlacementEpoch(pool.Mode, pg.PlacementEpoch)
	if completion.GetEpoch() != 0 && completion.GetEpoch() <= epoch {
		return nil
	}
	if current == nil || len(current.Permit) != migrationPermitSize || epoch == math.MaxUint64 ||
		completion.GetEpoch() != epoch+1 || proof.GetShardId() != pg.CoreIndex ||
		!listContain(current.Targets, int(reporter)) || len(completion.GetMembers()) != len(current.Targets) {
		return fmt.Errorf("target completion does not match the authorized placement")
	}
	for slot, member := range completion.GetMembers() {
		if int(member) != current.Targets[slot] {
			return fmt.Errorf("target completion has different ordered members")
		}
	}
	if completion.GetActivated() {
		if len(current.RetiredSources) != len(pg.OsdList) || !listContain(current.ReadyTargets, int(reporter)) {
			return fmt.Errorf("target activation requires durable retirement of every source")
		}
		if listContain(current.ActiveTargets, int(reporter)) {
			if len(current.ActiveTargets) == len(current.Targets) {
				return c.publishImmutablePlacement(ctx, pool, key, pg)
			}
			return nil
		}
		transition := *current
		transition.ActiveTargets = append(append([]int(nil), current.ActiveTargets...), int(reporter))
		sort.Ints(transition.ActiveTargets)
		pg.ImmutableTransition = &transition
		if len(transition.ActiveTargets) == len(transition.Targets) {
			return c.publishImmutablePlacement(ctx, pool, key, pg)
		}
		return c.commitImmutableTransition(ctx, pool, key, pg, false)
	}
	if listContain(current.ReadyTargets, int(reporter)) {
		return nil
	}
	transition := *current
	transition.ReadyTargets = append(append([]int(nil), current.ReadyTargets...), int(reporter))
	sort.Ints(transition.ReadyTargets)
	pg.ImmutableTransition = &transition
	return c.commitImmutableTransition(ctx, pool, key, pg, len(transition.ReadyTargets) == len(transition.Targets))
}

func (c *Cluster) ObserveImmutableSourceRetirement(ctx context.Context, reporter int32, proof *msg.OSDObservedPG) error {
	epoch := proof.GetRetiredPlacementEpoch()
	if epoch == 0 {
		return nil
	}
	if proof.GetMode() != msg.PoolMode_IMMUTABLE || proof.GetPoolId() > math.MaxInt32 ||
		proof.GetState() != msg.OSDObservedPGState_OSD_PG_FROZEN || proof.GetSealedPlacementEpoch() != epoch {
		return fmt.Errorf("invalid immutable source retirement observation")
	}
	c.mutation.Lock()
	defer c.mutation.Unlock()
	key := strconv.FormatUint(proof.GetPgId(), 10)
	pool, pg, err := c.immutableTransitionPG(PoolID(proof.GetPoolId()), key)
	if err != nil {
		return err
	}
	current := pg.ImmutableTransition
	if epoch < publishedPlacementEpoch(pool.Mode, pg.PlacementEpoch) {
		return nil
	}
	if current == nil || len(current.ReadyTargets) != len(current.Targets) ||
		epoch != publishedPlacementEpoch(pool.Mode, pg.PlacementEpoch) || proof.GetShardId() != pg.CoreIndex ||
		!listContain(pg.OsdList, int(reporter)) || len(proof.GetMembers()) != len(pg.OsdList) {
		return fmt.Errorf("source retirement does not match the authorized placement")
	}
	for slot, member := range proof.GetMembers() {
		if int(member) != pg.OsdList[slot] {
			return fmt.Errorf("source retirement has different ordered members")
		}
	}
	if listContain(current.RetiredSources, int(reporter)) {
		return nil
	}
	transition := *current
	transition.RetiredSources = append(append([]int(nil), current.RetiredSources...), int(reporter))
	sort.Ints(transition.RetiredSources)
	pg.ImmutableTransition = &transition
	return c.commitImmutableTransition(ctx, pool, key, pg, len(transition.RetiredSources) == len(pg.OsdList))
}

func (c *Cluster) publishImmutablePlacement(ctx context.Context, pool *PoolConfig, key string, ready PGConfig) error {
	transition := ready.ImmutableTransition
	if transition == nil || len(transition.ActiveTargets) != len(ready.OsdList) {
		return fmt.Errorf("publication requires every target to be durably activated")
	}
	next := clonePool(pool)
	next.PoolPgMap.PgMap[key] = ready
	if err := validateFixedPlacement(pool, next); err != nil {
		return err
	}
	ready.OsdList = append([]int(nil), transition.Targets...)
	ready.PlacementEpoch = publishedPlacementEpoch(pool.Mode, ready.PlacementEpoch) + 1
	ready.ImmutableTransition = nil
	c.reconcilePgHealth(&ready, pool.PGSize, true, pool.readQuorum())
	ready.Version++
	next.PoolPgMap.Version++
	next.PoolPgMap.PgMap[key] = ready
	return c.persistPool(ctx, next)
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
