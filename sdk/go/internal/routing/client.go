package routing

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	"omnistorage/sdk/go/internal/ec"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
	transportgrpc "omnistorage/sdk/go/internal/transport/monitorgrpc"
)

// Target is the resolved Protobuf data endpoint for one PG request.
type Target struct {
	PoolID             uint64
	PGID               uint64
	PlacementEpoch     uint64
	OSDID              int32
	Endpoints          []Endpoint
	Immutable          bool
	ImmutableCopies    uint32
	ImmutableWriteAcks uint32
	Erasure            ec.Scheme
}

const InitialPlacementEpoch uint64 = 1

func (target Target) Epoch() uint64 {
	if target.PlacementEpoch == 0 {
		return InitialPlacementEpoch
	}
	return target.PlacementEpoch
}

type Placement struct {
	cluster ClusterMap
	poolID  uint64
	pg      PG
}

func (p Placement) Immutable() bool { return p.pg.Immutable }

func (p Placement) Replicas() []Target { return immutableReplicaTargets(p.cluster, p.poolID, p.pg) }

func (c *Client) PlaceChunk(ctx context.Context, poolID, chunkID uint64) (Placement, error) {
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], chunkID)
	return c.Place(ctx, poolID, string(key[:]))
}

// Client resolves placement and observed leaders from the Monitor cluster map.
type Client struct {
	monitors         []string
	monitorTransport *transportgrpc.Client
	transport        *transport.DataRPC
	mu               sync.Mutex
	generation       uint64
	maps             map[uint64]cachedMap
}

const routeCacheTTL = time.Second

type cachedMap struct {
	cluster ClusterMap
	expires time.Time
	leaders map[int32]LeaderHint
}

// Invalidate discards placement hints after a retryable data error. Generation
// fencing prevents an older, concurrent discovery from repopulating the cache.
func (c *Client) Invalidate(poolID uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	delete(c.maps, poolID)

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
	placement, err := c.Place(ctx, poolID, objectID)
	if err != nil {
		return Target{}, err
	}
	return c.ResolveLeader(ctx, placement)
}

func (c *Client) Place(ctx context.Context, poolID uint64, objectID string) (Placement, error) {
	if ctx != nil && ctx.Err() != nil {
		return Placement{}, ctx.Err()
	}
	if objectID == "" {
		return Placement{}, fmt.Errorf("object id is empty")
	}
	cluster, err := c.clusterMap(ctx, poolID)
	if err != nil {
		return Placement{}, err
	}
	pg, err := selectPG(cluster.PGs, poolID, objectID)
	if err != nil {
		return Placement{}, err
	}
	return Placement{cluster, poolID, pg}, nil
}

func immutableReplicaTargets(cluster ClusterMap, poolID uint64, pg PG) []Target {
	targets := make([]Target, 0, len(pg.Replicas))
	for _, osdID := range pg.Replicas {
		target := Target{PoolID: poolID, PGID: uint64(pg.ID), OSDID: osdID, Immutable: true,
			PlacementEpoch:  pg.PlacementEpoch,
			ImmutableCopies: pg.ImmutableCopies, ImmutableWriteAcks: pg.ImmutableWriteAcks, Erasure: pg.Erasure}
		if osd, ok := cluster.OSDs[osdID]; ok && osd.Up && osd.In {
			if shard, ok := osd.Shards[pg.ShardID]; ok {
				target.Endpoints = shard.endpoints(osd.Address)
			}
		}
		targets = append(targets, target)
	}
	return targets
}

func (c *Client) ListPGs(ctx context.Context, poolID uint64) ([]Placement, error) {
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

	placements := make([]Placement, 0, len(pgs))
	for _, pg := range pgs {
		placements = append(placements, Placement{cluster, poolID, pg})
	}
	return placements, nil
}

func (c *Client) ResolveLeader(ctx context.Context, placement Placement) (Target, error) {
	if ctx != nil && ctx.Err() != nil {
		return Target{}, ctx.Err()
	}
	poolID, pg := placement.poolID, placement.pg
	if pg.Immutable {
		return Target{}, fmt.Errorf("pool %d PG %d is immutable and has no leader", poolID, pg.ID)
	}
	leader := c.knownLeader(placement)
	if leader.Term != 0 {
		if target, ok := c.replicaTarget(placement, leader.OSDID); ok {
			return target, nil
		}
	}
	if target, ok := c.RecoverLeader(ctx, placement, nil, nil); ok {
		return target, nil
	}
	return Target{}, fmt.Errorf("pool %d PG %d: Monitor has no usable leader on shard %d: %w",
		poolID, pg.ID, pg.ShardID,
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

func (c *Client) clusterMap(ctx context.Context, poolID uint64) (ClusterMap, error) {
	if ctx != nil && ctx.Err() != nil {
		return ClusterMap{}, ctx.Err()
	}
	if c == nil {
		return ClusterMap{}, fmt.Errorf("placement client is not configured")
	}
	c.mu.Lock()
	generation := c.generation
	cached, ok := c.maps[poolID]
	c.mu.Unlock()
	if ok && time.Now().Before(cached.expires) {
		return cached.cluster, nil
	}
	if len(c.monitors) == 0 {
		return ClusterMap{}, fmt.Errorf("placement client is not configured")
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
	next := cachedMap{cluster: cluster, expires: time.Now().Add(routeCacheTTL)}
	if exists && sameTopology(current.cluster, cluster) {
		next.leaders = current.leaders
	}
	c.maps[poolID] = next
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

func (c *Client) AllocateChunkIDRange(ctx context.Context) (start, end uint64, err error) {
	request := &monitorpb.Request{Union: &monitorpb.Request_AllocateChunkIdRange{
		AllocateChunkIdRange: &monitorpb.AllocateChunkIDRangeRequest{},
	}}
	response, err := queryMonitor(ctx, c, request, func(reply *monitorpb.Response) (interface{}, error) {
		ids := reply.GetChunkIdRange()
		if ids == nil || ids.GetStartId() == 0 || ids.GetEndId() < ids.GetStartId() {
			return nil, fmt.Errorf("Monitor returned an invalid chunk ID range")
		}
		return ids, nil
	})
	if err != nil {
		return 0, 0, err
	}
	ids := response.(*monitorpb.AllocateChunkIDRangeResponse)
	return ids.GetStartId(), ids.GetEndId(), nil
}

func queryMonitor(ctx context.Context, c *Client, request *monitorpb.Request, decode func(*monitorpb.Response) (interface{}, error)) (interface{}, error) {
	// Monitor gRPC is leader-only.  A follower deliberately has no serving
	// endpoint, so trying the configured addresses serially can spend one dial
	// timeout per follower before reaching the leader.  That is especially
	// harmful because clusterMap is part of every data operation. Fan out to
	// candidates and accept the first valid reply. Unselected ranges are burned.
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
