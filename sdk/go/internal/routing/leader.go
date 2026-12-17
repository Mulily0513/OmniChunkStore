package routing

import (
	"context"
	"errors"
	"time"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
)

type LeaderHint struct {
	OSDID int32
	Term  uint64
}

type LeaderError struct {
	Hint LeaderHint
	Err  error
}

func (e *LeaderError) Error() string { return e.Err.Error() }
func (e *LeaderError) Unwrap() error { return e.Err }

func sameTopology(left, right ClusterMap) bool {
	return left.OSDMapEpoch == right.OSDMapEpoch && left.PGMapEpoch == right.PGMapEpoch
}

func (c *Client) replicaTarget(p Placement, id int32) (Target, bool) {
	osd, exists := p.cluster.OSDs[id]
	if !exists || !osd.Up || !osd.In || !containsReplica(p.pg.Replicas, id) {
		return Target{}, false
	}
	shard, exists := osd.Shards[p.pg.ShardID]
	if !exists {
		return Target{}, false
	}
	endpoints := shard.endpoints(osd.Address)
	if !c.transport.Supports(endpoints) {
		return Target{}, false
	}
	return Target{PoolID: p.poolID, PGID: uint64(p.pg.ID), OSDID: id, Endpoints: endpoints}, true
}

func (c *Client) knownLeader(p Placement) LeaderHint {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.knownLeaderLocked(p)
}

func (c *Client) knownLeaderLocked(p Placement) LeaderHint {
	observed := LeaderHint{p.pg.ObservedLeaderID, p.pg.ObservedLeaderTerm}
	if cached, ok := c.maps[p.poolID]; ok && sameTopology(cached.cluster, p.cluster) {
		if hint := cached.leaders[p.pg.ID]; hint.Term > observed.Term {
			return hint
		}
	}
	return observed
}

func (c *Client) acceptLeader(p Placement, rejected *Target, hint LeaderHint) (Target, bool) {
	if hint.Term == 0 || (rejected != nil && hint.OSDID == rejected.OSDID) {
		return Target{}, false
	}
	target, ok := c.replicaTarget(p, hint.OSDID)
	if !ok {
		return Target{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	known := c.knownLeaderLocked(p)
	if hint.Term < known.Term || (hint.Term == known.Term && hint.OSDID != known.OSDID) {
		return Target{}, false
	}
	if cached, ok := c.maps[p.poolID]; ok {
		if !sameTopology(cached.cluster, p.cluster) {
			return Target{}, false
		}
		if cached.leaders == nil {
			cached.leaders = make(map[int32]LeaderHint)
			c.maps[p.poolID] = cached
		}
		cached.leaders[p.pg.ID] = hint
	}
	return target, true
}

func (c *Client) RecoverLeader(ctx context.Context, p Placement, rejected *Target, err error) (Target, bool) {
	var hint *LeaderError
	if errors.As(err, &hint) {
		if target, ok := c.acceptLeader(p, rejected, hint.Hint); ok {
			return target, true
		}
	}
	if rejected != nil {
		if target, ok := c.acceptLeader(p, rejected, c.knownLeader(p)); ok {
			return target, true
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, 450*time.Millisecond)
	defer cancel()
	request := &datapb.LookupLeaderRequest{PoolId: p.poolID, PgId: uint64(p.pg.ID)}
	for _, replica := range p.pg.Replicas {
		if ctx.Err() != nil {
			break
		}
		candidate, ok := c.replicaTarget(p, replica)
		if !ok || (rejected != nil && replica == rejected.OSDID) {
			continue
		}
		probe, done := context.WithTimeout(ctx, 150*time.Millisecond)
		reply := &datapb.LookupLeaderReply{}
		callErr := c.transport.CallProto(probe, candidate.Endpoints, "osd.rpc_service_osd", "lookup_leader", request, reply)
		done()
		if callErr != nil || reply.GetState() != 0 || reply.GetLeader() == nil {
			continue
		}
		leader := reply.GetLeader()
		if target, ok := c.acceptLeader(p, rejected, LeaderHint{leader.GetOsdId(), leader.GetTerm()}); ok {
			return target, true
		}
	}
	return Target{}, false
}

func TryLeaderRecovery(err error) bool {
	var wire *status.StatusError
	return errors.Is(err, transport.ErrConnect) ||
		(errors.As(err, &wire) && wire.Status == status.StatusNotLeader)
}
