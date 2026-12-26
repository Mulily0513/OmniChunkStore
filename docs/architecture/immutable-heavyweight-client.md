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

## Backup Read and request budgets (P1)

`Config.BackupRead.Inflight` opts native data reads into a bounded speculative
race. `Delay` is fixed when nonzero; otherwise it is twice the primary's latency
EWMA, with a 2 ms minimum. At most one speculative request is launched, and
`PerOSD` caps speculative requests to each OSD. If admission fails, the request
uses ordinary sequential failover. An unsuccessful race also continues through
the untried replicas without resending either participant.

Each participant owns a separate reply. After OSD checksum verification, only
the winner may copy into `ReadAt` storage or transfer a lease. The coordinator
cancels the loser without waiting for it on the caller's path; budgets remain
reserved until late replies are released. RDMA speculative workers wait for
completion cleanup before releasing their budgets. Native client shutdown
cancels logical requests, joins speculative workers, then closes the transport.
With Backup Read disabled there is no speculative receive or extra copy.

`Config.NativeRequestTimeout` is a deadline for the entire logical operation;
`RequestTimeout` is still the transport setting, and `MaxRetries` remains the
existing write/delete retry limit. An earlier caller deadline takes precedence.

Verified in personal WSL: Go SDK race suite, TCP socket test for a late losing
reply and immediate destination reuse, and RDMA-enabled SDK build/unit tests.
The delayed DMA test uses synthetic leases; a live RDMA slow-peer fault run is
still required. The feature does not change the Pool durability policy.

## Versioned all-ACK replication (P1)

The Monitor stores an immutable pool policy `(version=1, N, W=N)` and sends it
once per pool map. The CLI accepts `--pg-size 1`, `2` or `3` for Immutable.
Missing policies mean legacy 3/3 only. Placement requires distinct OSDs in the
configured failure domains. Both SDK and OSD control plane check advertised
membership size before using it; a missing or failed endpoint never lowers W.
Unknown policies and W<N are rejected. Membership remains fixed.

The OSD persists only the local PG member set plus its existing epoch, using
config format 2 for one- and two-member PGs. Three-member PGs and all Chunk
records retain their existing format. Deploy updated Monitor, OSDs and clients
before creating smaller pools; older components cannot serve the new policies.
Intent records retain the public three-slot array and use trailing zeros for
smaller sets. Reclaim checks the exact original set; JuiceFS packing journals
need the matching validation update before using smaller pools.

Verified in personal WSL: CLI and Monitor tests, SDK race tests, C++ config and
control plane tests, protocol regeneration with byte comparison, and a real
three-OSD TCP/SPDK io_uring cluster. For 1/1, 2/2 and 3/3 the cluster verified
direct payload readback from every member, stale epoch rejection, SDK read,
delete and absence. The matching JuiceFS journal and storage package tests
passed. This run used file-backed devices; no RDMA fault or physical NVMe claim
is made from it.
