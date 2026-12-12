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
| `src/monitor/placement` | Authoritative pool mode, PG placement and OSD map. No per-Chunk records, allocation or commit RPC. |
| `sdk/go/internal/routing`, `internal/transport` | Shared placement cache, typed endpoints, TCP/RDMA selection, connection health and retry. Leader discovery is Mutable only. |
| `sdk/go/internal/immutable` | One fixed placement per mutation; send to all members directly and require three distinct durable acknowledgements. |
| `src/chunkserver/pg/immutable` | Local create/checksum, reads, tombstones, fixed epoch and recovery. No consensus or peer RPC. |
| `src/chunkserver/localstore` | Shard-owned BlobStore, local Chunk-to-blob index and durable data/metadata IO. |

Immutable `PutChunk` and `Delete` do not contact Monitor when the placement is cached. An SDK cache miss fetches only the cluster map. The immutable data path has no Primary, Leader or Decision Raft. `WriteAt` is Mutable only; `PutChunk` is Immutable only. See [Immutable replication](immutable-replication.md) for the storage contract.

Pangu's [FAST '23 paper](https://www.usenix.org/conference/fast23/presentation/li-qiang-deployed) motivates client-side direct replication and backup reads, and [NSDI '21](https://www.usenix.org/conference/nsdi21/presentation/gao) describes its RDMA storage path. V1 borrows those boundaries, not Pangu's complete protocol: V1 uses fixed three-of-three acknowledgement, no Chasing, no per-Chunk Master metadata, and delegates file publication to JuiceFS's COW metadata engine.

`TestLiveHeavyweightPublicAPI` and `make integration-omnistore` exercise actual OSDs. `make integration-juicefs` exercises the adapter and file path. Use new test disks and matching SDK, Monitor and OSD builds. Historical test reports about the old protocols do not cover V1.
