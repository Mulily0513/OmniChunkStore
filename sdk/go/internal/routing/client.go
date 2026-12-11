package routing

import (
	"context"
	"fmt"
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
	transportgrpc "omnistorage/sdk/go/internal/transport/monitorgrpc"
)

// Target is the resolved Protobuf data endpoint for one PG request.
type Target struct {
	PoolID                uint64
	PGID                  uint64
	OSDID                 int32
	Endpoints             []Endpoint
	Immutable             bool
	ImmutableDecisionRaft bool
}

// Client discovers the cluster map through the Monitor protobuf RPC and then
// asks an OSD for the current PG leader over the shared data-plane Protobuf
// RPC protocol.
// Maps and discovered leaders are short-lived hints, not authority. The OSD
// still checks leadership/membership on every request; retryable failures
// invalidate the hints before rediscovery.
type Client struct {
	monitors         []string
	monitorTransport *transportgrpc.Client
	transport        *transport.DataRPC
	mu               sync.Mutex
	generation       uint64
	maps             map[uint64]cachedMap
	leaders          map[pgKey]cachedTarget
}

const routeCacheTTL = time.Second

type pgKey struct{ pool, pg uint64 }
type cachedMap struct {
	cluster ClusterMap
	expires time.Time
}
type cachedTarget struct {
	target  Target
	expires time.Time
}

// Invalidate discards placement hints after a retryable data error. Generation
// fencing prevents an older, concurrent discovery from repopulating the cache.
func (c *Client) Invalidate(poolID uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	delete(c.maps, poolID)
	for key := range c.leaders {
		if key.pool == poolID {
			delete(c.leaders, key)
		}
	}
}

// SetMonitorStageObserver forwards bounded gRPC transport timings from the
// routing client's Monitor transport. The callback is optional and intended
// for the SDK's existing observability registry.
func (c *Client) SetMonitorStageObserver(observer func(stage string, elapsed time.Duration, err error)) {
	if c != nil && c.monitorTransport != nil {
		c.monitorTransport.SetStageObserver(observer)
	}
}

const defaultMonitorRPCPort = "3333"

func New(monitors []string, transport *transport.DataRPC) (*Client, error) {
	if len(monitors) == 0 {
		return nil, fmt.Errorf("at least one monitor address is required")
	}
	if transport == nil {
		return nil, fmt.Errorf("transport is required")
	}
	return &Client{
		monitors:         append([]string(nil), monitors...),
		monitorTransport: transportgrpc.New(5*time.Second, 10*time.Second),
		transport:        transport,
	}, nil
}

func (c *Client) Resolve(ctx context.Context, poolID uint64, objectID string) (Target, error) {
	return c.ResolveWithExcludedOSDs(ctx, poolID, objectID, nil)
}

// ResolveWithExcludedOSDs resolves a PG leader while ignoring OSDs that have
// already failed during the current client operation. A follower can
// temporarily advertise the previous leader while Raft is electing a new
// one; excluding a target after a failed data RPC prevents the SDK from
// repeatedly dialing the same stale endpoint.
func (c *Client) ResolveWithExcludedOSDs(
	ctx context.Context,
	poolID uint64,
	objectID string,
	excludedOSDs map[int32]struct{},
) (Target, error) {
	return c.resolveObject(ctx, poolID, objectID, excludedOSDs, false)
}

func (c *Client) ResolveRead(ctx context.Context, poolID uint64, objectID string,
	excludedOSDs map[int32]struct{},
) (Target, error) {
	return c.resolveObject(ctx, poolID, objectID, excludedOSDs, true)
}

func (c *Client) resolveObject(
	ctx context.Context,
	poolID uint64,
	objectID string,
	excludedOSDs map[int32]struct{},
	allowImmutableReplica bool,
) (Target, error) {
	if ctx != nil && ctx.Err() != nil {
		return Target{}, ctx.Err()
	}
	if c == nil || len(c.monitors) == 0 {
		return Target{}, fmt.Errorf("placement client is not configured")
	}
	if objectID == "" {
		return Target{}, fmt.Errorf("object id is empty")
	}
	cluster, err := c.clusterMap(ctx, poolID)
	if err != nil {
		return Target{}, err
	}
	pg, err := selectPG(cluster.PGs, poolID, objectID)
	if err != nil {
		return Target{}, err
	}
	if allowImmutableReplica && pg.Immutable {
		leader, err := c.resolvePG(ctx, cluster, poolID, pg, nil)
		if err != nil || leader.ImmutableDecisionRaft {
			return leader, err
		}
		for _, target := range immutableReplicaTargets(cluster, poolID, pg) {
			if _, excluded := excludedOSDs[target.OSDID]; excluded {
				continue
			}
			if c.transport.Supports(target.Endpoints) {
				return target, nil
			}
		}
		return Target{}, &MonitorError{Status: status.StatusOSDDown}
	}
	return c.resolvePG(ctx, cluster, poolID, pg, excludedOSDs)
}

func (c *Client) IsImmutable(ctx context.Context, poolID uint64, objectID string) (bool, error) {
	cluster, err := c.clusterMap(ctx, poolID)
	if err != nil {
		return false, err
	}
	pg, err := selectPG(cluster.PGs, poolID, objectID)
	if err != nil {
		return false, err
	}
	return pg.Immutable, nil
}

func (c *Client) ResolveImmutableReplicas(ctx context.Context, poolID uint64, objectID string) ([]Target, error) {
	if objectID == "" {
		return nil, fmt.Errorf("object id is empty")
	}
	cluster, err := c.clusterMap(ctx, poolID)
	if err != nil {
		return nil, err
	}
	pg, err := selectPG(cluster.PGs, poolID, objectID)
	if err != nil {
		return nil, err
	}
	if !pg.Immutable || len(pg.Replicas) == 0 {
		return nil, fmt.Errorf("pool %d PG %d has no immutable placement", poolID, pg.ID)
	}
	return immutableReplicaTargets(cluster, poolID, pg), nil
}

func immutableReplicaTargets(cluster ClusterMap, poolID uint64, pg PG) []Target {
	targets := make([]Target, 0, len(pg.Replicas))
	for _, osdID := range pg.Replicas {
		target := Target{PoolID: poolID, PGID: uint64(pg.ID), OSDID: osdID, Immutable: true}
		if osd, ok := cluster.OSDs[osdID]; ok && osd.Up && osd.In {
			if shard, ok := osd.Shards[pg.PrimaryShard]; ok {
				target.Endpoints = shard.endpoints(osd.Address)
			}
		}
		targets = append(targets, target)
	}
	return targets
}

func (c *Client) ListPGs(ctx context.Context, poolID uint64) ([]Target, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if c == nil || len(c.monitors) == 0 {
		return nil, fmt.Errorf("placement client is not configured")
	}
	if poolID == 0 || poolID > uint64(^uint32(0)>>1) {
		return nil, fmt.Errorf("pool id %d is invalid", poolID)
	}
	cluster, err := c.clusterMap(ctx, poolID)
	if err != nil {
		return nil, err
	}

	pgs := make([]PG, 0, len(cluster.PGs))
	for _, pg := range cluster.PGs {
		if pg.PoolID == int32(poolID) {
			pgs = append(pgs, pg)
		}
	}
	if len(pgs) == 0 {
		return nil, &MonitorError{Status: status.StatusNotFound}
	}
	sort.Slice(pgs, func(i, j int) bool { return pgs[i].ID < pgs[j].ID })

	targets := make([]Target, 0, len(pgs))
	for _, pg := range pgs {
		target, err := c.resolvePG(ctx, cluster, poolID, pg, nil)
		if err != nil {
			// Listing must not silently omit an unavailable PG.  Returning the
			// error lets the caller retry after placement converges.
			return nil, err
		}
		targets = append(targets, target)
	}
	return targets, nil
}

func (c *Client) resolvePG(
	ctx context.Context,
	cluster ClusterMap,
	poolID uint64,
	pg PG,
	excludedOSDs map[int32]struct{},
) (Target, error) {
	key := pgKey{poolID, uint64(pg.ID)}
	c.mu.Lock()
	generation := c.generation
	cached, ok := c.leaders[key]
	c.mu.Unlock()
	_, excluded := excludedOSDs[cached.target.OSDID]
	if ok && !excluded && time.Now().Before(cached.expires) && containsReplica(pg.Replicas, cached.target.OSDID) {
		return cached.target, nil
	}
	var lastErr error
	for _, osdID := range pg.Replicas {
		if _, excluded := excludedOSDs[osdID]; excluded {
			continue
		}
		osd, ok := cluster.OSDs[osdID]
		if !ok || !osd.Up || !osd.In {
			continue
		}
		shard, ok := osd.Shards[pg.PrimaryShard]
		if !ok || !c.transport.Supports(shard.endpoints(osd.Address)) {
			shard, ok = firstShard(osd.Shards, func(shard Shard) bool {
				return c.transport.Supports(shard.endpoints(osd.Address))
			})
		}
		if !ok {
			lastErr = transport.ErrNoEndpoint
			continue
		}
		request := &datapb.GetLeaderRequest{PoolId: poolID, PgId: uint64(pg.ID)}
		response := &datapb.GetLeaderReply{}
		callErr := c.transport.CallProto(ctx, shard.endpoints(osd.Address), "osd.rpc_service_osd", "get_leader", request, response)
		if callErr != nil {
			lastErr = callErr
			continue
		}
		if response.GetState() != 0 {
			lastErr = fmt.Errorf("pool %d PG %d: OSD %d get_leader state=%d: %w",
				poolID, pg.ID, osdID, response.GetState(), dataStateError(response.GetState()))
			continue
		}
		leaderID := response.GetLeaderId()
		if _, excluded := excludedOSDs[leaderID]; excluded {
			lastErr = fmt.Errorf("pool %d PG %d: OSD %d advertises excluded leader %d: %w",
				poolID, pg.ID, osdID, leaderID,
				&status.StatusError{Service: status.ServiceOSD, Opcode: status.OpGetLeader, Status: status.StatusRetryLater})
			continue
		}
		if !containsReplica(pg.Replicas, leaderID) {
			lastErr = fmt.Errorf("pool %d PG %d: OSD %d advertises leader %d outside replicas %v: %w",
				poolID, pg.ID, osdID, leaderID, pg.Replicas,
				&status.StatusError{Service: status.ServiceOSD, Opcode: status.OpGetLeader, Status: status.StatusRetryLater})
			continue
		}
		leaderAddress := string(response.GetLeaderAddr())
		leaderPort := response.GetLeaderPort()
		var endpoints []Endpoint
		var typed bool
		if leader, ok := cluster.OSDs[leaderID]; ok {
			if leaderShard, ok := leader.Shards[pg.PrimaryShard]; ok {
				typed = leaderShard.TypedEndpoints
				if typed || shard.TypedEndpoints {
					endpoints = leaderShard.endpoints(leader.Address)
				}
			}
		}
		if !typed && !shard.TypedEndpoints && leaderAddress != "" && leaderPort > 0 && leaderPort <= 65535 {
			endpoints = []Endpoint{{Transport: TransportTCP, Address: leaderAddress, Port: uint16(leaderPort)}}
		}
		if !c.transport.Supports(endpoints) {
			lastErr = fmt.Errorf("pool %d PG %d: leader %d: %w", poolID, pg.ID, leaderID, transport.ErrNoEndpoint)
			continue
		}
		target := Target{PoolID: poolID, PGID: uint64(pg.ID), OSDID: leaderID, Endpoints: endpoints,
			Immutable: pg.Immutable, ImmutableDecisionRaft: pg.Immutable && response.GetImmutableDecisionRaft()}
		c.mu.Lock()
		if generation == c.generation {
			if c.leaders == nil {
				c.leaders = make(map[pgKey]cachedTarget)
			}
			c.leaders[key] = cachedTarget{target, time.Now().Add(routeCacheTTL)}
		}
		c.mu.Unlock()
		return target, nil
	}
	if lastErr != nil {
		return Target{}, lastErr
	}
	return Target{}, fmt.Errorf("pool %d PG %d: no eligible replica in %v (excluded=%v, OSDs=%v): %w",
		poolID, pg.ID, pg.Replicas, excludedOSDs, cluster.OSDs,
		&status.StatusError{Service: status.ServiceOSD, Opcode: status.OpGetLeader, Status: status.StatusRetryLater})
}

func containsReplica(replicas []int32, osdID int32) bool {
	for _, replica := range replicas {
		if replica == osdID {
			return true
		}
	}
	return false
}

func dataStateError(state int32) error {
	switch state {
	case -2, -144, -162:
		return &status.StatusError{Service: status.ServiceOSD, Opcode: status.OpGetLeader, Status: status.StatusNotFound}
	case -135:
		return &status.StatusError{Service: status.ServiceOSD, Opcode: status.OpGetLeader, Status: status.StatusNotLeader}
	case -143, -147, -149, -150, -152, -153, -154:
		return &status.StatusError{Service: status.ServiceOSD, Opcode: status.OpGetLeader, Status: status.StatusRetryLater}
	default:
		return &status.StatusError{Service: status.ServiceOSD, Opcode: status.OpGetLeader, Status: status.StatusInternalError}
	}
}

func (c *Client) clusterMap(ctx context.Context, poolID uint64) (ClusterMap, error) {
	if ctx != nil && ctx.Err() != nil {
		return ClusterMap{}, ctx.Err()
	}
	c.mu.Lock()
	generation := c.generation
	cached, ok := c.maps[poolID]
	c.mu.Unlock()
	if ok && time.Now().Before(cached.expires) {
		return cached.cluster, nil
	}
	cluster, err := c.fetchClusterMap(ctx, poolID)
	if err != nil {
		return ClusterMap{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if generation != c.generation {
		return ClusterMap{}, &status.StatusError{Status: status.StatusRetryLater}
	}
	current, exists := c.maps[poolID]
	if exists && (cluster.PGMapEpoch < current.cluster.PGMapEpoch || cluster.OSDMapEpoch < current.cluster.OSDMapEpoch) {
		return current.cluster, nil
	}
	if c.maps == nil {
		c.maps = make(map[uint64]cachedMap)
	}
	c.maps[poolID] = cachedMap{cluster, time.Now().Add(routeCacheTTL)}
	return cluster, nil
}

func (c *Client) fetchClusterMap(ctx context.Context, poolID uint64) (ClusterMap, error) {
	request, err := NewGetClusterMapRequest(poolID)
	if err != nil {
		return ClusterMap{}, err
	}
	result, err := queryMonitor(ctx, c, request, func(response *monitorpb.Response) (interface{}, error) {
		return DecodeGetClusterMapResponse(response, poolID)
	})
	if err != nil {
		return ClusterMap{}, err
	}
	return result.(ClusterMap), nil
}

func (c *Client) QueryImmutableDecision(ctx context.Context, poolID, pgID, epoch uint64, objectID string) (*monitorpb.ImmutableDecisionResult, error) {
	if poolID == 0 || epoch == 0 || objectID == "" {
		return nil, fmt.Errorf("invalid immutable decision query")
	}
	request := &monitorpb.Request{Union: &monitorpb.Request_ImmutableDecisionQuery{
		ImmutableDecisionQuery: &monitorpb.ImmutableDecisionQuery{
			PoolId: poolID, PgId: pgID, PlacementEpoch: epoch, ObjectId: []byte(objectID),
		},
	}}
	result, err := queryMonitor(ctx, c, request, func(response *monitorpb.Response) (interface{}, error) {
		decision := response.GetImmutableDecisionResult()
		if decision == nil {
			return nil, fmt.Errorf("monitor did not return an immutable decision")
		}
		switch decision.GetState() {
		case monitorpb.ImmutableDecisionResult_MISSING:
			return decision, nil
		case monitorpb.ImmutableDecisionResult_RESERVED, monitorpb.ImmutableDecisionResult_COMMITTED, monitorpb.ImmutableDecisionResult_DELETED:
			if decision.GetPlacementEpoch() == epoch && len(decision.GetSha256()) == 32 {
				return decision, nil
			}
		}
		return nil, fmt.Errorf("invalid immutable decision for placement epoch %d", epoch)
	})
	if err != nil {
		return nil, err
	}
	return result.(*monitorpb.ImmutableDecisionResult), nil
}

func queryMonitor(ctx context.Context, c *Client, request *monitorpb.Request, decode func(*monitorpb.Response) (interface{}, error)) (interface{}, error) {
	// Monitor gRPC is leader-only.  A follower deliberately has no serving
	// endpoint, so trying the configured addresses serially can spend one dial
	// timeout per follower before reaching the leader.  That is especially
	// harmful because clusterMap is part of every data operation.  Fan out the
	// read-only discovery request and use the first valid response instead.
	if ctx == nil {
		ctx = context.Background()
	}
	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	type result struct {
		value interface{}
		err   error
	}
	results := make(chan result, len(c.monitors))
	for _, monitor := range c.monitors {
		address := normalizeMonitorAddress(monitor)
		go func() {
			response, callErr := c.monitorTransport.Call(requestCtx, address, request)
			if callErr != nil {
				results <- result{err: callErr}
				return
			}
			value, decodeErr := decode(response)
			results <- result{value: value, err: decodeErr}
		}()
	}

	var lastErr error
	for range c.monitors {
		select {
		case <-ctx.Done():
			if lastErr != nil {
				return nil, lastErr
			}
			return nil, ctx.Err()
		case current := <-results:
			if current.err == nil {
				return current.value, nil
			}
			lastErr = current.err
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("all monitors failed")
	}
	return nil, lastErr
}

func normalizeMonitorAddress(address string) string {
	if _, _, err := net.SplitHostPort(address); err == nil {
		return address
	}
	if strings.Count(address, ":") == 0 {
		return net.JoinHostPort(address, defaultMonitorRPCPort)
	}
	return address
}

func selectPG(pgs []PG, poolID uint64, objectID string) (PG, error) {
	if poolID > uint64(^uint32(0)>>1) {
		return PG{}, fmt.Errorf("pool id %d is too large", poolID)
	}
	poolPGs := make([]PG, 0, len(pgs))
	for _, pg := range pgs {
		if pg.PoolID == int32(poolID) {
			poolPGs = append(poolPGs, pg)
		}
	}
	if len(poolPGs) == 0 {
		return PG{}, &MonitorError{Status: status.StatusNotFound}
	}
	// FastBlock's client uses Jenkins hash(objectID) % pg_count. PG IDs are
	// normally dense from zero, but matching the ID first avoids depending on
	// protobuf map/list order.
	pgID := int32(jenkinsHash(objectID) % uint32(len(poolPGs)))
	for _, pg := range poolPGs {
		if pg.ID == pgID {
			return pg, nil
		}
	}
	sort.Slice(poolPGs, func(i, j int) bool { return poolPGs[i].ID < poolPGs[j].ID })
	return poolPGs[int(jenkinsHash(objectID)%uint32(len(poolPGs)))], nil
}

func firstShard(shards map[uint32]Shard, eligible func(Shard) bool) (Shard, bool) {
	if len(shards) == 0 {
		return Shard{}, false
	}
	ids := make([]uint32, 0, len(shards))
	for id := range shards {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		if shard := shards[id]; eligible(shard) {
			return shard, true
		}
	}
	return Shard{}, false
}

func jenkinsHash(s string) uint32 {
	k := []byte(s)
	length := uint32(len(k))
	a, b, c := uint32(0x9e3779b9), uint32(0x9e3779b9), uint32(0)
	for len(k) >= 12 {
		a += uint32(k[0]) | uint32(k[1])<<8 | uint32(k[2])<<16 | uint32(k[3])<<24
		b += uint32(k[4]) | uint32(k[5])<<8 | uint32(k[6])<<16 | uint32(k[7])<<24
		c += uint32(k[8]) | uint32(k[9])<<8 | uint32(k[10])<<16 | uint32(k[11])<<24
		a, b, c = mix(a, b, c)
		k = k[12:]
	}
	c += length
	switch len(k) {
	case 11:
		c += uint32(k[10]) << 24
		fallthrough
	case 10:
		c += uint32(k[9]) << 16
		fallthrough
	case 9:
		c += uint32(k[8]) << 8
		fallthrough
	case 8:
		b += uint32(k[7]) << 24
		fallthrough
	case 7:
		b += uint32(k[6]) << 16
		fallthrough
	case 6:
		b += uint32(k[5]) << 8
		fallthrough
	case 5:
		b += uint32(k[4])
		fallthrough
	case 4:
		a += uint32(k[3]) << 24
		fallthrough
	case 3:
		a += uint32(k[2]) << 16
		fallthrough
	case 2:
		a += uint32(k[1]) << 8
		fallthrough
	case 1:
		a += uint32(k[0])
	}
	_, _, c = mix(a, b, c)
	return c
}

func mix(a, b, c uint32) (uint32, uint32, uint32) {
	a -= b
	a -= c
	a ^= c >> 13
	b -= c
	b -= a
	b ^= a << 8
	c -= a
	c -= b
	c ^= b >> 13
	a -= b
	a -= c
	a ^= c >> 12
	b -= c
	b -= a
	b ^= a << 16
	c -= a
	c -= b
	c ^= b >> 5
	a -= b
	a -= c
	a ^= c >> 3
	b -= c
	b -= a
	b ^= a << 10
	c -= a
	c -= b
	c ^= b >> 15
	return a, b, c
}
