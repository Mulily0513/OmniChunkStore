# Heavyweight Client

One SDK serves both pool types. Monitor owns cluster membership, topology,
pool configuration and placement; it is not in the object decision or
payload path. The SDK caches placement, discovers the current PG leader and
selects an advertised TCP or RDMA endpoint according to its transport policy.

```text
                         Monitor (pool map and OSD endpoints)
                           ^
                           | discovery
Application ── Go SDK ─────┴── Mutable leader ───── Multi-Raft ── replicas
                 │                    └──────────── LocalStore
                 ├──────────── Immutable leader ─── Decision Raft (metadata)
                 └── direct Prepare ── Immutable PG replicas ── LocalStore (payload)
```

| API | Mutable pool | Immutable pool |
| --- | --- | --- |
| `WriteAt` | Range write through the PG leader | Unsupported |
| `PutChunk` | Unsupported | Reserve, direct Prepare, Commit, leader Publish |
| `ReadChunk`, `ReadChunkInto` | Read through the PG leader | Leader read, with a leader-validated backup path |
| `Stat` | PG leader | PG leader checks the decision and local published record |
| `ListChunks` | Merge leader pages across PGs | Same merge, with visibility checked by each Decision Raft leader |
| `Delete` | Mutable Raft mutation | Durable Decision Raft delete intent and asynchronous replica cleanup |

The two pool types share transport, routing and the public API, not their write
protocols. `PutChunk` is create-only: replaying the same size and digest is
idempotent, a different identity conflicts, and a tombstoned ID cannot be
reused. The SDK does not own long-lived publication, repair or delete duties.
See [Immutable replication](immutable-replication.md) for the persistence and
recovery details.

## Provisioning and verification

Use the same revision of SDK, Monitor and OSD in a fresh development cluster.
Create Immutable pools with `omnistorectl pool create --mode immutable` and
choose `--immutable-min-copy` if the default of all replicas is not intended.
There is no import, migration, backfill, or fallback to a Monitor-owned object
protocol. An old Immutable disk without Decision Raft is rejected, not
converted or reformatted automatically.

For a fresh three-replica cluster, `TestLiveHeavyweightPublicAPI` exercises the
public API including duplicate and conflicting writes, range reads, list,
delete, stale-epoch rejection, and empty and 4 MiB objects.
`TestLiveImmutableDecisionRaftSDK` adds explicit Decision Raft coverage, with
opt-in phases for restart, leader changes, incomplete publication, MinCopy and
tombstone replay. Set the test fixture variables documented in those tests;
ordinary `go test` skips live cluster cases when no fixture is configured.
