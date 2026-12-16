# Monitor architecture

Previously, the process entry point assembled Monitor and the `server/`
package mixed RPC handling with leadership callbacks. `osdmanager/` and
`placement/` shared mutable package state.

```text
src/monitor/
|-- monitor.go, leader.go, config_sync.go, observability.go
|-- cluster/
|-- config/
|   `-- settings/
|-- coordination/
|-- metadata/
|-- observability/
|-- placement/
|-- service/
`-- transport/
    |-- grpc/
    `-- protocol/generated/
```

| Module | Responsibility | Monitor dependencies |
| --- | --- | --- |
| Application | Assemble modules and own the process and leader lifecycles | Coordination, Metadata, Cluster, Config, Service, Transport, Observability |
| Service | Validate RPCs, call business modules and report request telemetry | Cluster, Config, Observability, protocol types |
| Cluster | Own OSD, Pool, PG, topology, health and reconciliation | Placement, Metadata, Observability, protocol types |
| Placement | Calculate initial layouts, replacement targets and rebalance plans | Observability for diagnostic logs |
| Config | Bootstrap options, centralized settings and applied revisions | Metadata for centralized settings |
| Coordination | Acquire, renew and release Monitor leadership | Metadata, Observability |
| Metadata | Embedded etcd, KV, revisions, transactions and leases | Observability |
| Transport | Bind and drain gRPC | Observability, protocol types |
| Observability | Logging, tracing and metrics | No Monitor business packages |

## State and durability

Each leadership term creates a Cluster. A mutation lock serializes admin
writes and reconciliation. The writer prepares OSD and Pool/PG candidates in
private, commits the metadata through etcd, then publishes the new map and
its version. Readers retain the previous committed state during slow writes.
PG task queues use both the Pool and PG IDs. An OSD returning to In commits
its map and the pending rebalance marker in one transaction.

Existing election, OSD, Pool and configuration keys retain their persisted
formats. Config settings use the existing RPCs and schema. Applied config
refresh runs on every Monitor, including followers.

## Lifecycle and fencing

1. Start the local embedded etcd member and load centralized configuration.
2. Claim the existing election key through a lease and compare-and-put.
   Use the key creation revision as the term's write fence.
3. Restore Cluster state before starting background workers and serving RPCs.
4. End the term on renewal failure, stale fencing, or an uncertain write.
   Cancel and drain RPCs, join workers, and release the lease.
5. Acquire a new fence and restore from etcd before resuming writes. A
   timed-out write that committed before the old fence was released is visible
   during this restore.

Each Monitor uses its own etcd member as the client endpoint. Embedded etcd
continues to enforce quorum. The configuration and Cluster APIs use fenced
transactions on the leader.

## Placement

`Initial` takes domains with OSD IDs and shard counts and returns membership
and shard per PG. `RemapTargets` takes eligible domains, an OSD load snapshot
and retained members. `Rebalance` takes a snapshot of layouts and eligibility.
Cluster applies the plans and decides PG state and version changes. Immutable
V1 only uses initial placement and health reconciliation for its fixed members.

Run Monitor Go tests with `go test -race -count=1 ./...` from `src/monitor`.
The manual `tests/integration/omnistore/cluster/config-monitor-failover.sh`
script verifies leader failover and config revisions. Set
`OMNISTORE_TEST_PAUSE_LEADER=1` to test lease expiry, resume the old Monitor
and verify a subsequent election.
Set `OMNISTORE_TEST_ISOLATE_LEADER=1` for a separate run that disconnects
the old Monitor from the test network and then reconnects it.
