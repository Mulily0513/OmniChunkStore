package routing

import (
	"omnistorage/sdk/go/internal/ec"
	"omnistorage/sdk/go/internal/transport"
)

// ClusterMap is the transport-neutral placement view built from the Monitor's
// Protobuf response. It contains no wire encoding; requests and responses use
// the generated Monitor Protobuf messages.
type ClusterMap struct {
	OSDMapEpoch uint64
	PGMapEpoch  uint64
	OSDs        map[int32]OSD
	PGs         []PG
}

type OSD struct {
	ID      int32
	Address string
	Up      bool
	In      bool
	Shards  map[uint32]Shard
}

type Shard struct {
	ID             uint32
	Endpoints      []Endpoint
	LegacyPort     uint16
	TypedEndpoints bool
}

type Transport = transport.Transport

const (
	TransportTCP  = transport.TCP
	TransportRDMA = transport.RDMA
)

type Endpoint = transport.Endpoint

func (s Shard) endpoints(legacyHost string) []Endpoint {
	if s.TypedEndpoints {
		return s.Endpoints
	}
	if s.LegacyPort != 0 && legacyHost != "" {
		return []Endpoint{{Transport: TransportTCP, Address: legacyHost, Port: s.LegacyPort}}
	}
	return nil
}

func (s Shard) endpoint(transport Transport, legacyHost string) Endpoint {
	for _, endpoint := range s.Endpoints {
		if endpoint.Transport == transport {
			return endpoint
		}
	}
	if !s.TypedEndpoints && transport == TransportTCP {
		return Endpoint{Transport: transport, Address: legacyHost, Port: s.LegacyPort}
	}
	return Endpoint{}
}

type PG struct {
	ObservedLeaderID   int32
	ObservedLeaderTerm uint64
	PoolID             int32
	ID                 int32
	State              uint32
	PlacementEpoch     uint64
	ShardID            uint32
	Replicas           []int32
	Immutable          bool
	ImmutableCopies    uint32
	ImmutableWriteAcks uint32
	Erasure            ec.Scheme
}
