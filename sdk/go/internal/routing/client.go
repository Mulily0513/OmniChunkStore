package routing

import (
	"context"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport/datatcp"
	transportgrpc "omnistorage/sdk/go/internal/transport/monitorgrpc"
)

// Target is the resolved Protobuf data endpoint for one PG request.
type Target struct {
	PoolID uint64
	PGID   uint64
	OSDID  int32
	Host   string
	Port   uint16
}

func (t Target) Address() string {
	return net.JoinHostPort(t.Host, strconv.Itoa(int(t.Port)))
}

// Client discovers the cluster map through the Monitor protobuf RPC and then
// asks an OSD for the current PG leader over the shared data-plane Protobuf
// RPC protocol.
// It deliberately owns no cache yet; a fresh map keeps the MVP correct while
// leader changes and Monitor failover are being wired up.
type Client struct {
	monitors         []string
	monitorTransport *transportgrpc.Client
	transport        *datatcp.Client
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

func New(monitors []string, transport *datatcp.Client) (*Client, error) {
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
	return c.resolvePG(ctx, cluster, poolID, pg, excludedOSDs)
}

func (c *Client) ListPGs(ctx context.Context, poolID uint64) ([]Target, error) {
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
	var lastErr error
	for _, osdID := range pg.Replicas {
		if _, excluded := excludedOSDs[osdID]; excluded {
			continue
		}
		osd, ok := cluster.OSDs[osdID]
		if !ok || !osd.Up || !osd.In || osd.Address == "" {
			continue
		}
		shard, ok := osd.Shards[pg.PrimaryShard]
		if !ok || shard.Port == 0 {
			shard, ok = firstShard(osd.Shards)
		}
		if !ok || shard.Port == 0 {
			continue
		}
		address := net.JoinHostPort(osd.Address, strconv.Itoa(int(shard.Port)))
		request := &datapb.GetLeaderRequest{PoolId: poolID, PgId: uint64(pg.ID)}
		response := &datapb.GetLeaderReply{}
		callErr := c.transport.CallProto(ctx, address, "osd.rpc_service_osd", "get_leader", request, response)
		if callErr != nil {
			lastErr = callErr
			continue
		}
		if response.GetState() != 0 {
			lastErr = dataStateError(response.GetState())
			continue
		}
		leaderID := response.GetLeaderId()
		if _, excluded := excludedOSDs[leaderID]; excluded {
			lastErr = &status.StatusError{Service: status.ServiceOSD, Opcode: status.OpGetLeader, Status: status.StatusRetryLater}
			continue
		}
		if !containsReplica(pg.Replicas, leaderID) {
			lastErr = &status.StatusError{Service: status.ServiceOSD, Opcode: status.OpGetLeader, Status: status.StatusRetryLater}
			continue
		}
		leaderAddress := string(response.GetLeaderAddr())
		leaderPort := response.GetLeaderPort()
		if leaderAddress == "" || leaderPort <= 0 || leaderPort > 65535 {
			lastErr = &status.StatusError{Service: status.ServiceOSD, Opcode: status.OpGetLeader, Status: status.StatusRetryLater}
			continue
		}
		return Target{PoolID: poolID, PGID: uint64(pg.ID), OSDID: leaderID, Host: leaderAddress, Port: uint16(leaderPort)}, nil
	}
	if lastErr != nil {
		return Target{}, lastErr
	}
	return Target{}, &status.StatusError{Service: status.ServiceOSD, Opcode: status.OpGetLeader, Status: status.StatusRetryLater}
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
	request, err := NewGetClusterMapRequest(poolID)
	if err != nil {
		return ClusterMap{}, err
	}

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
		cluster ClusterMap
		err     error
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
			cluster, decodeErr := DecodeGetClusterMapResponse(response, poolID)
			results <- result{cluster: cluster, err: decodeErr}
		}()
	}

	var lastErr error
	for range c.monitors {
		select {
		case <-ctx.Done():
			if lastErr != nil {
				return ClusterMap{}, lastErr
			}
			return ClusterMap{}, ctx.Err()
		case current := <-results:
			if current.err == nil {
				return current.cluster, nil
			}
			lastErr = current.err
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("all monitors failed")
	}
	return ClusterMap{}, lastErr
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

func firstShard(shards map[uint32]Shard) (Shard, bool) {
	if len(shards) == 0 {
		return Shard{}, false
	}
	ids := make([]uint32, 0, len(shards))
	for id := range shards {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return shards[ids[0]], true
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
