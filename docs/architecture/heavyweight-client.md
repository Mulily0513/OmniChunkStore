# Heavyweight Client V1

```text
Monitor + etcd ── Pool / PG / OSD map ── SDK placement cache
                                              │
JuiceFS COW ── Go SDK ── DataRPC TCP/RDMA ─────┤
                                              ├─ Mutable leader → Multi-Raft → LocalStore
                                              └─ Immutable OSD × 3 → local PG → LocalStore
```

| Module | Responsibility |
| --- | --- |
| `src/monitor/placement` | Authoritative pool mode, PG placement and OSD map. Allocates numeric ID ranges with etcd CAS; no per-Chunk records or commit RPC. |
| `sdk/go`, `internal/routing`, `internal/transport` | Validate and observe SDK operations, resolve mode and replicas from the same PG/OSD map snapshot, and share the TCP/RDMA data path and endpoint health. |
| `sdk/go/internal/mutable` | Resolve the Monitor-observed Raft leader from the placement snapshot, classify retryable outcomes, and refresh the snapshot on routing failure. |
| `sdk/go/internal/immutable` | Allocate numeric IDs, send directly to all configured members, and require all durable acknowledgements. Reads and Stat can fall back to another member. |
| `src/chunkserver/pg/manager` | Look up data and peer RPCs in the receiving Shard's local registry. Each path applies its own generation, mode, role and operation-state checks. |
| `src/chunkserver/pg/immutable` | Local create/checksum, reads, tombstones, fixed epoch and recovery. No consensus or peer RPC. |
| `src/chunkserver/localstore` | Shard-owned BlobStore, local Chunk-to-blob index and durable data/metadata IO. |

Immutable `PutChunk` normally uses a cached ID range and placement. The SDK contacts Monitor to reserve a range or refresh placement, not to commit each chunk. Mutable requests go directly to the owning Shard of the leader in that map; if the observation or endpoint is missing, the SDK retries against a refreshed map rather than probing OSDs. An OSD still authoritatively checks its role when serving a request. `WriteAt` is Mutable only; `PutChunk` is Immutable only. See [Immutable replication](immutable-replication.md) for the storage contract.

Both modes report SDK operation latency, result and retry counts, along with `placement` and `data_rpc` spans. Mutable leader discovery has a separate `leader_resolution` stage. Immutable data spans cover each backup-read attempt or replica RPC, and retry metrics count backup attempts and new-ID write retries rather than counting initial fan-out as retries.

Pangu's [FAST '23 paper](https://www.usenix.org/conference/fast23/presentation/li-qiang-deployed) motivates client-side direct replication and backup reads, and [NSDI '21](https://www.usenix.org/conference/nsdi21/presentation/gao) describes its RDMA storage path. The current implementation borrows those boundaries, not Pangu's complete protocol: it uses all-replica acknowledgement, no Chasing, no per-Chunk Master metadata, and delegates file publication to JuiceFS's COW metadata engine.

`TestLiveHeavyweightPublicAPI` and `make integration SUITE=omnistore` exercise actual OSDs. `make integration SUITE=juicefs` exercises the adapter and file path. Use new test disks and matching SDK, Monitor and OSD builds. Historical test reports about the old protocols do not cover V1.
