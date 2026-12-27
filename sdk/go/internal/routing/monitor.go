package routing

import (
	"fmt"
	"math"

	"omnistorage/sdk/go/internal/ec"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	"omnistorage/sdk/go/internal/status"
)

// MonitorError represents an application-level error returned inside the
// Monitor protobuf response. Transport failures are returned directly by the
// gRPC client.
type MonitorError struct {
	Status uint32
}

func (e *MonitorError) Error() string {
	return fmt.Sprintf("Monitor RPC failed: status=%d", e.Status)
}

// NewGetClusterMapRequest builds the protobuf request used by the Monitor
// control-plane gRPC endpoint.
func NewGetClusterMapRequest(poolID uint64) (*monitorpb.Request, error) {
	if poolID == 0 || poolID > math.MaxInt32 {
		return nil, fmt.Errorf("pool id %d does not fit the monitor protocol", poolID)
	}
	return &monitorpb.Request{
		Union: &monitorpb.Request_GetClusterMapRequest{
			GetClusterMapRequest: &monitorpb.GetClusterMapRequest{
				GomRequest: &monitorpb.GetOsdMapRequest{
					Currentversion: -1,
				},
				GpmRequest: &monitorpb.GetPgMapRequest{
					PoolVersions: map[int32]int64{int32(poolID): -1},
				},
			},
		},
	}, nil
}

// DecodeGetClusterMapResponse converts a typed Monitor protobuf response into
// the SDK's transport-neutral cluster map. The SDK only needs the live OSD
// endpoints and the PG replica membership; versioning and pool names remain
// Monitor implementation details.
func DecodeGetClusterMapResponse(response *monitorpb.Response, poolID uint64) (ClusterMap, error) {
	if poolID == 0 || poolID > math.MaxInt32 {
		return ClusterMap{}, fmt.Errorf("pool id %d does not fit the monitor protocol", poolID)
	}
	if response == nil {
		return ClusterMap{}, fmt.Errorf("Monitor returned an empty response")
	}
	cluster := response.GetGetClusterMapResponse()
	if cluster == nil || cluster.GetGomResponse() == nil || cluster.GetGpmResponse() == nil {
		return ClusterMap{}, fmt.Errorf("monitor response does not contain a cluster map")
	}

	osdResponse := cluster.GetGomResponse()
	if osdResponse.GetErrorcode() == monitorpb.OsdMapErrorCode_noOsdsExist {
		return ClusterMap{}, &MonitorError{Status: status.StatusOSDDown}
	}
	if osdResponse.GetErrorcode() != monitorpb.OsdMapErrorCode_ok {
		return ClusterMap{}, &MonitorError{Status: status.StatusRetryLater}
	}

	pgResponse := cluster.GetGpmResponse()
	poolKey := int32(poolID)
	switch pgResponse.GetErrorcode()[poolKey] {
	case monitorpb.GetPgMapErrorCode_PgMapclusterNoPools:
		return ClusterMap{}, &MonitorError{Status: status.StatusNotFound}
	case monitorpb.GetPgMapErrorCode_pgMapclientVersionHigher,
		monitorpb.GetPgMapErrorCode_PgMapSameVersion:
		return ClusterMap{}, &MonitorError{Status: status.StatusRetryLater}
	}

	result := ClusterMap{
		OSDMapEpoch: uint64(osdResponse.GetOsdmapversion()),
		OSDs:        make(map[int32]OSD, len(osdResponse.GetOsds())),
	}
	if version, ok := pgResponse.GetPoolidPgmapversion()[poolKey]; ok && version >= 0 {
		result.PGMapEpoch = uint64(version)
	}
	for _, info := range osdResponse.GetOsds() {
		if info == nil {
			continue
		}
		osd := OSD{
			ID:      info.GetOsdid(),
			Address: info.GetAddress(),
			In:      info.GetIsin(),
			Up:      info.GetIsup(),
			Shards:  make(map[uint32]Shard, len(info.GetShardedPorts())),
		}
		for shardID, shardInfo := range info.GetShardedPorts() {
			if shardInfo == nil {
				continue
			}
			shard := Shard{ID: shardID, TypedEndpoints: len(shardInfo.GetEndpoints()) != 0}
			if shard.TypedEndpoints {
				for _, endpoint := range shardInfo.GetEndpoints() {
					var transport Transport
					switch endpoint.GetTransport() {
					case monitorpb.EndpointTransport_ENDPOINT_TRANSPORT_TCP:
						transport = TransportTCP
					case monitorpb.EndpointTransport_ENDPOINT_TRANSPORT_RDMA:
						transport = TransportRDMA
					default:
						continue
					}
					port := endpoint.GetPort()
					if endpoint.GetAddress() == "" || port == 0 || port > math.MaxUint16 || shard.endpoint(transport, "").Port != 0 {
						return ClusterMap{}, fmt.Errorf("osd %d shard %d has invalid or duplicate %s endpoint", osd.ID, shardID, transport)
					}
					shard.Endpoints = append(shard.Endpoints, Endpoint{Transport: transport, Address: endpoint.GetAddress(), Port: uint16(port)})
				}
			} else {
				port := shardInfo.GetPort()
				if port == 0 || port > math.MaxUint16 {
					return ClusterMap{}, fmt.Errorf("osd %d shard %d has invalid rpc port %d", osd.ID, shardID, port)
				}
				shard.LegacyPort = uint16(port)
			}
			osd.Shards[shardID] = shard
		}
		result.OSDs[osd.ID] = osd
	}

	pgInfos, ok := pgResponse.GetPgs()[poolKey]
	if !ok || pgInfos == nil {
		return ClusterMap{}, &MonitorError{Status: status.StatusNotFound}
	}
	result.PGs = make([]PG, 0, len(pgInfos.GetPi()))
	policy := pgInfos.GetReplication()
	var scheme ec.Scheme
	if erasure := policy.GetErasure(); erasure != nil {
		scheme = ec.Scheme{Data: int(erasure.Data), Parity: int(erasure.Parity)}
		if policy.Version != 3 || policy.Replicas != 0 || policy.WriteAcks != 0 || erasure.Version != ec.LayoutVersion || !scheme.Supported() {
			return ClusterMap{}, fmt.Errorf("pool %d has an unsupported erasure policy", poolKey)
		}
	}
	allReplicas := policy.GetVersion() == 1 && policy.GetReplicas() >= 1 && policy.GetReplicas() <= 3 && policy.GetWriteAcks() == policy.GetReplicas()
	quorum := policy.GetVersion() == 2 && policy.GetReplicas() == 3 && policy.GetWriteAcks() == 2
	if policy != nil && !allReplicas && !quorum && !scheme.Supported() {
		return ClusterMap{}, fmt.Errorf("pool %d has an unsupported replication policy", poolKey)
	}
	for _, info := range pgInfos.GetPi() {
		if info == nil {
			continue
		}
		mode := info.GetMode()
		if mode != monitorpb.PoolMode_MUTABLE && mode != monitorpb.PoolMode_IMMUTABLE {
			return ClusterMap{}, fmt.Errorf("pool %d PG %d has unsupported mode %d", poolKey, info.GetPgid(), mode)
		}
		const pgRemapped = 1 << 4
		if mode == monitorpb.PoolMode_IMMUTABLE && (info.GetState()&pgRemapped != 0 ||
			len(info.GetNewosdid()) != 0 || info.GetConfirmedMembershipIndex() != 0) {
			return ClusterMap{}, fmt.Errorf("immutable pool %d PG %d has an unsupported remap", poolKey, info.GetPgid())
		}
		replicas := append([]int32(nil), info.GetOsdid()...)
		if scheme.Supported() {
			if mode != monitorpb.PoolMode_IMMUTABLE || len(replicas) != scheme.Data+scheme.Parity {
				return ClusterMap{}, fmt.Errorf("pool %d PG %d does not match its erasure policy", poolKey, info.GetPgid())
			}
			seen := make(map[int32]bool, len(replicas))
			for _, node := range replicas {
				if node <= 0 || seen[node] {
					return ClusterMap{}, fmt.Errorf("pool %d PG %d has invalid erasure placement", poolKey, info.GetPgid())
				}
				seen[node] = true
			}
		}
		if policy != nil && !scheme.Supported() && (mode != monitorpb.PoolMode_IMMUTABLE || uint32(len(replicas)) != policy.Replicas) {
			return ClusterMap{}, fmt.Errorf("pool %d PG %d does not match its replication policy", poolKey, info.GetPgid())
		}
		result.PGs = append(result.PGs, PG{
			PlacementEpoch:     info.GetPlacementEpoch(),
			Immutable:          mode == monitorpb.PoolMode_IMMUTABLE,
			ImmutableCopies:    policy.GetReplicas(),
			ImmutableWriteAcks: policy.GetWriteAcks(),
			Erasure:            scheme,
			PoolID:             poolKey,
			ID:                 info.GetPgid(),
			State:              uint32(info.GetState()),
			ShardID:            info.GetCoreindex(),
			Replicas:           replicas,
			ObservedLeaderID:   info.GetObservedLeaderId(),
			ObservedLeaderTerm: info.GetObservedLeaderTerm(),
		})
	}
	return result, nil
}
