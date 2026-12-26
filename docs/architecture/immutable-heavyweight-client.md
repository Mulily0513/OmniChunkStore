# Immutable heavyweight client upgrade

## Baseline: `5cd2c8f6`

| Component | Authority and lifecycle |
| --- | --- |
| Native SDK | Owns logical request cancellation, ChunkID allocation, per-attempt placement, caller-supplied intent registration, and returned leases. A Put borrows the caller's data until all sends finish. |
| Immutable SDK | Owns checksums, first-success replica reads, and concurrent writes/deletes that require all three durable ACKs. A retry allocates a fresh ID; an uncertain send is not treated as unsent. |
| Routing | Owns cached per-pool ClusterMap snapshots and Mutable leader decisions. Cache invalidation fences in-flight refresh; placement includes each legal member even if it has no usable endpoint. |
| Transport | Owns endpoint calls, RDMA payload registration and completion, and TCP fallback. It must not own replica order or durability decisions. |
| Monitor | Owns authoritative Pool, PG and OSD topology plus persistent ChunkID ranges. The current Immutable membership is fixed; health state is not a write quorum. |
| Immutable PG | Validates identity, local membership, epoch, and checksums; flushes data before the LIVE record and persists DELETED before releasing data clusters. A tombstone blocks late writes. |
| LocalStore | Owns blob and metadata durability. Local restart recovers object indexes; it is not a distributed repair protocol. |
| JuiceFS | Registers write attempts in metadata before send and publishes successful refs through its own COW metadata. GC reclaims abandoned attempts only with matching replica placement. Page leases are transferred to cache owners when supported. |

## Implementation gates

1. Separate native SDK assembly, read, write/reclaim, and lease code without wire changes. Compare SDK tests against the exact baseline archive.
2. Add SDK-local health and replica scheduling to existing read entrances. Retain sequential fallback and never count application errors as failed transport.
3. Add bounded Backup Read and SLA options. The race must use independent receive leases; only the elected result may copy into a caller destination. Drain or release the loser before destroying transport resources.
4. Carry an explicit Pool replication policy through Monitor, Placement, SDK, OSD, and intent recovery. Keep old pools at 3/3; leave W<N disabled until the next gate.
5. Design and implement durable commit evidence plus bounded server repair, including delete fencing and placement transitions, before enabling early ACK. A local LIVE record or two transient client ACKs alone cannot prove global commit. Preserve Non-stop Write intent recovery across SDK failure.
6. Add versioned EC layout, complete-fragment commit, range reconstruction, and server-side recovery without changing the logical ChunkID API. Reject unsupported policies rather than falling back to replication.
7. Verify faults, Mutable and JuiceFS compatibility, DMA ownership, metrics and performance; document hardware limitations separately from simulations.

The gates are ordered dependencies, not a claim that later features are available.

## SDK read scheduling (P0)

Each native client tracks OSD access quality independently. Read and Stat choose
from the request's own placement snapshot. Normal reads choose one replica;
retry attempts use other legal replicas. A caller deadline, cancellation,
business result, or corruption does not count as an OSD transport failure.
A cooled replica can receive one demand-driven recovery probe; latency samples
expire so a previously slow healthy replica can be sampled again. If all usable
replicas are skipped, a read can try one fallback, limited to one concurrent
fallback per isolated OSD. Skipped replicas cannot prove global absence.
Inactive health entries expire without a periodic background worker. Health
does not remove any member from the write fan-out or change the 3/3 ACK rule.

Verified in personal WSL: all Go SDK tests and race tests for `internal/health`
and `internal/immutable`. No cluster or hardware performance claim is made here.
