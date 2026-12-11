package routing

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
	Port           uint16
	TCPHost        string
	TypedEndpoints bool
}

type PG struct {
	PoolID       int32
	ID           int32
	State        uint32
	PrimaryShard uint32
	Replicas     []int32
}
