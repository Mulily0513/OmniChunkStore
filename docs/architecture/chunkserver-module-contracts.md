# ChunkServer module contracts

| Module | Main interfaces | ChunkServer dependencies |
| --- | --- | --- |
| Service | ControlPlane and DataPlane, PG Manager requests and PG events | PG, Transport, Runtime |
| PG | PG Manager, PG events, public query types | LocalStore, Transport, Runtime |
| LocalStore | Storage Manager, ObjectStore, LogStore, KVStore and storage flush | Runtime |
| Transport | RPC channel, client, server, controller, endpoint and connection cache | Runtime |
| Runtime | Shard dispatch, owner-thread Pollers, DMA buffers and configuration snapshots | Third-party libraries |

OSD assembles the modules and starts and stops them. Each module owns its
metric definitions. OSD registers them with a single Prometheus registry.

## Runtime

`core_sharded::invoke_on` executes inline on the owner SPDK thread or posts to
it. A zero return means the task was accepted. An error means the callable
will not execute and the caller is responsible for any error completion.
An inline task can reenter its caller. Register and unregister a Poller on its
owner thread. Drain queued work and finish callbacks before destroying shard
state. Storage lifecycle completions return to the coordinator when message
delivery succeeds and fall back to the completing thread if dispatch fails.
DMA buffer views borrow storage. Keep the owning buffer alive through
the last asynchronous consumer, including transport completions.

## LocalStore and PG

Choose the owner shard for store initialization, access and recovery. LocalStore
selects that shard's BlobStore and channel. Recovery callbacks may still carry
an open blob handle. The scan registry retains it until recovery adopts it with
`take_recovered_blob`, and the receiving store then owns its close. PG
interprets its own persisted metadata. Store operations may complete inline,
so ownership and callback state must be prepared before submission.

I/O submission, I/O completion, data durability, metadata durability and local
visibility are separate milestones. A write completion alone does not certify
durability. `storage_flush` submits the owner's device barrier. Immutable
writes preserve the data flush, LIVE metadata persistence, metadata flush and
ACK order. Mutable PG retains the Raft log and KV persistence barriers. The
public PG list response contains PG-owned values.

## Transport and Service

Use Transport's RPC channel and server lifecycle through the public API.
The connection owns socket, QP and CQ state. The controller does not
implement per-request Protobuf cancellation. Connection shutdown cancels
pending work and deadlines terminate waiting for a response. Keep request, response, controller
and borrowed buffers valid until the terminal callback. A timeout does not
prove that the peer skipped the request. Retry only when the operation's
idempotency or the caller's protocol permits it. An RDMA registration can be
released after the network operation and its completion have retired.

Each Shard owns its DataPlane and PG Manager on its SPDK thread. SDK and peer
RPCs use the target Shard endpoint; DataPlane dispatches directly to its local
PG Manager, without consulting ControlPlane or forwarding to another Shard.
The caller must refresh stale routing rather than rely on server-side forwarding.

The OSD-wide ControlPlane owns management RPCs and uses asynchronous Shard
messages for lifecycle operations. PG Managers report local state transitions
to its owner thread. `GetStatus` pages an ordered observation index by
`(pool_id, pg_id)`; pagination is not a cluster-wide transactional snapshot.
Local PG lifecycle, Raft leadership and committed membership proof are separate
observations. Losing leadership does not remove the local PG, and a frozen
Immutable replica is not reported active.

Quiesce the listeners and control plane before draining PG work. Close peer
connections and release storage resources after their consumers stop.

## Configuration publication

ControlPlane receives the desired snapshot and reports the effective values.
LocalStore validates the slow I/O threshold and Transport validates the TCP
in-flight limit. OSD orders validation before application. The threshold is
applied dynamically through its atomic value. The TCP limit is applied before
creating the connection cache, and a live cache keeps its existing limit so
a changed value remains pending restart.

## Module tests

Configure a CMake build with the repository toolchain and dependencies. Run
`make test-runtime`, `make test-transport`, `make test-localstore`,
`make test-pg` or `make test-service` inside that build environment.
`BUILD_DIR` selects the configured directory and defaults to `build`.
The commands build the owning library and the selected test binaries. The
legacy LocalStore demo links Raft and is a cross-module integration fixture.

The manual `make test-localstore-spdk` uses a sparse temporary io_uring
device for ObjectStore, LogStore and KVStore without launching a cluster.
