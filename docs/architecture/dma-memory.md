# ChunkServer DMA memory model

This page describes the current implementation. It is not a claim of full
end-to-end zero-copy.

## Ownership and layout

The Runtime memory layer provides two types:

- dma_buffer is a copyable owning handle. Copies retain the same pool slot;
  the slot returns to its original pool only after the last handle is released.
- buffer_view is a bounded, non-owning range. Its owner must outlive every
  asynchronous user of the view.

dma_buffer_pool is a fixed-capacity, per-Shard large-payload pool. At startup
it reserves one NUMA-aware SPDK DMA region per Shard and uses an SPDK mempool
of slot descriptors with caches disabled. It never falls back to an unbounded
allocator. Allocation failure is immediate, so a caller must return its
existing resource-exhaustion status or apply its own bounded backpressure.

The legacy 4 KiB spdk_buffer pool remains in Runtime for LogStore/KV record
serialization. Its total budget remains 512 MiB per OSD, split among the data
Shards. This is a separate small-record use case, not a second large-payload
allocator.

## Payload budget

dma_payload_pool_mb configures the aggregate large-payload budget per OSD.
The default is 128 MiB; accepted values are 5-512 MiB. Each Shard receives the
same whole number of 4 MiB + 4 KiB blocks:

    blocks_per_shard =
      floor(floor(budget_MiB * 1 MiB / (4 MiB + 4 KiB)) / shard_count)

Any division remainder is left unreserved. Startup fails if the budget cannot
provide at least one block to every Shard. The extra 4 KiB covers the existing
RDMA framing and its 512-byte final-segment padding around a maximum 4 MiB
payload. The 512 MiB small-buffer budget is additional to this configured
large-payload budget.

## Module use

- OSD creates the Shard pools after the SPDK Runtime and Shards start, before
  LocalStore and PG recovery. Mkfs does not reserve payload pools because it
  does not start request-serving PGs.
- PG Manager passes only a Shard's pool to its Immutable PGs. Mutable PG and
  LocalStore APIs do not learn about RDMA or MR registration.
- Immutable Prepare copies the protobuf-owned request bytes once into a
  pooled DMA buffer, clears only the physical-I/O padding, and passes that same
  address to ObjectStore. The lease ends in the BlobStore completion callback.
- Immutable Read fills a pooled buffer from ObjectStore and keeps its owning
  handle attached to large responses until the transport releases it.
- RDMA Transport owns WR/SGE/network contexts separately. Its per-Shard data
  pool registers the Runtime region once for that data pool's Protection
  Domain, then contexts borrow slices from a shared dma_buffer lease. The
  memory-pool API can also retain an existing dma_buffer and expose a bounded
  slice as an SGE without allocating another payload slot. This exact-address
  borrow path is covered by a software test, but transport_data does not yet
  route normal RPC response payloads through it. Receive and metadata contexts
  keep Transport-owned registered storage. Each distinct Protection Domain
  needs its own MR and lkey; keys are never shared across domains.
- TCP and RDMA keep their current wire framing and protocol.

## Thread and shutdown lifetime

Pools are indexed by Shard. The handle records its original state, so a handle
may cross a Shard boundary without copying payload bytes. The final release uses
the SPDK mempool's cache-disabled multi-producer/multi-consumer return path;
it does not send a message to a possibly stopped owner Reactor. The shared pool
state remains alive while any handle exists.

Shutdown stops accepting requests, drains listeners and write rings, stops
ControlPlane and PG work, drains outbound connections, then stops LocalStore.
RDMA server/client owners release their MRs while the SPDK DMA region is still
alive. After spdk_app_start returns, OSD closes payload-pool allocation,
checks for outstanding blocks, and then finalizes the legacy pool before SPDK
environment teardown. A shutdown-time pool check requires both the last
pool owner and the last pool-state owner to remain with the OSD; the block
counter is diagnostic and by itself does not prove that the final slot return
has finished. Data-server receive contexts are returned after QP destruction
on both disconnect and drain. If QP destruction, MR deregistration, or the
final pool checks fail, the process exits without continuing user-space DMA or
SPDK teardown. The same rule applies if MR rollback fails during construction.

## Known copies and validation boundary

The protobuf parser still materializes request bytes fields on the heap, so
Immutable Prepare has one protobuf-to-DMA copy. Immutable Read's attached
response owner avoids building another large protobuf std::string; TCP keeps
the external bytes with its segmented frame. RDMA currently serializes the
attached response into its registered transport payload region, so that path
still copies. This work does not change the protobuf wire format or the
RDMA remote-read protocol.

The Runtime/RDMA unit test verifies that several network contexts point into
one Runtime region, share its MR/lkey, and retain one slot until the final
context releases it. It also lends one allocation simultaneously to a
simulated storage owner and an RDMA context, verifies both address the same
bytes, and checks that only the final lease release returns the slot. Runtime tests also cover ownership, bounds, exhaustion,
reuse, alignment, cross-thread release, close, and MR registration failure
cleanup using mocks. These are software lifetime checks; they do not validate
real RNIC/NVMe DMA, NUMA placement, IOMMU behavior, or performance. No
real-hardware zero-copy claim is made.

## Integration verification

### Latest TCP/AIO and JuiceFS validation

`tcp-aio-reserve.Lmk6qJYl` passed the two-OSD TCP/AIO launcher test,
including SDK persistence across restart and startup rollback.
`juicefs-aio-libs.q1X2u2Qp` ran `tests/integration/juicefs/run.sh` against
three OSDs and a three-replica Immutable PG. The isolated Compose
overlay selected AMD64, mounted the current binaries and their build
libraries read-only, and used AIO and a non-overlapping test subnet.
The object, chunk, fs, vfs, and gateway suites, `TestCompact`, and command
`TestIntegration` passed. This does not validate io_uring, physical NVMe,
or the Immutable data path over RDMA.

### Shutdown changes: 2026-12-11

The isolated Linux/amd64 build with OCF disabled completed. All 22 C++
binaries listed by the `make unit` recipe ran successfully, including
`test_raft_log_trim`; its Go suites also passed. The two-OSD TCP/AIO
node-launcher test passed write, graceful shutdown, restart, read-back and
startup rollback in a network-isolated container using `docker run --init`.
A separate default-container `uring` mkfs probe failed with `EPERM` creating
the I/O channel and subsequently exited with SIGSEGV. This AIO pass does not
validate the io_uring backend or the RDMA shutdown path. The earlier RDMA
results below predate these shutdown changes.

### Earlier baseline

AMD64 C++ build and the Runtime/RDMA pool regressions passed. The two-OSD
TCP/AIO launcher scenario passed SDK write, shutdown, restart, read-back, and
startup rollback using 8 GiB sparse device images and cached Go dependencies.
The two-OSD Soft-RoCE scenario reached Raft Active and drained both OSDs.
It covers OSD peer connectivity and shutdown. The Go SDK uses TCP, so its
persistence scenario does not exercise large RDMA RPC payloads.

## Observability

The existing SPDK metrics poller samples capacity, used, free, peak and
allocation failures by Shard. The leased-payload metric sums each live slot
allocation request once, independent of the number of handles sharing it.
It excludes slot capacity reserved for alignment and unused room and does
not measure bytes actively being transferred by a device.

The RDMA gauge counts active MRs for shared Runtime payload regions across
Protection Domains. It excludes dedicated metadata and receive pools. The
Immutable Prepare counters record the explicit protobuf-to-DMA copies and
their byte totals. Remaining copies are described above.

When RDMA cannot reserve a reply encoding slot, it materializes the external
bytes into the existing protobuf response and returns the source DMA slot.
This adds a copy under pressure and allows queued encoders to acquire the
released slot. When an encoding slot is available immediately, the external
source is retained only through serialization.

A large RDMA RPC can borrow multiple slots. Every non-final slot ends on
a wire segment boundary. The final segment remains bounded by its slot.
The 8 MiB software regression checks both protobuf-owned and external
bytes, backpressure, byte-for-byte readback, and slot release. The updated
Soft-RoCE cluster passed Raft activation, exported two active shared MRs
per single-shard OSD, and drained both OSDs.

The native snapshot_pg_stress client also wrote and verified a 4 MiB object
against the two-OSD Soft-RoCE cluster using AIO file devices. Both OSDs drained
and the script returned DMA_RXE_4MIB_PASS. This run used a cached native client
and the rebuilt ChunkServer. WSL exposed rxe0 and no NVMe controller. Physical
RNIC/NVMe validation requires a host that exposes both devices to SPDK and verbs.

The rebuilt native client also verified an 8 MiB echo over Soft-RoCE using
OMNISTORE_PG_MODE=echo and OMNISTORE_PG_IO_SIZE=8388608. At 8 KiB per
segment, framing pushes the message to 1025 contexts. Configure
msg_client_data_memory_pool_capacity=2048 for this test. The default 1024
context client rejects the call before posting the request. With a 2048
context client and a 1024 context server, the server returns bad_request_body
without posting a READ for the oversized request. Both test clusters drained
after these checks.

For RDMA backpressure, each client connection bounds its ordinary and priority
submission queues separately using the client metadata-context capacity. The
server bounds its Shard backlog using server metadata-context capacity and
closes an overloaded connection before admitting another request. External
reply staging is bounded to eight payloads of at most 4 MiB per Shard.

The 4 MiB Soft-RoCE object write and read-back also passed with an older
client against the rebuilt OSDs and with the rebuilt client against older
OSDs. These runs cover point-to-point compatibility at the default segment
size. A rolling upgrade with mixed OSD binaries in one Raft group was not
part of these runs.

## Before and after

| Area | Before | Current |
| --- | --- | --- |
| Runtime DMA | Process-wide small pool and separate large allocations | Per-Shard small record pools and bounded large DMA regions |
| RDMA data | Transport-owned payload slabs and one registration per segment | Runtime-owned regions and one registration per region per PD |
| Immutable Prepare / Read | Per-operation SPDK allocation and explicit free | A DMA lease held until IO completion or response release |
| RPC ownership | External response holder owns a raw allocation | External response holder can retain the same Runtime lease |

Runtime owns memory/dma_buffer.h and memory/dma_buffer_pool.h/.cc. RDMA
registration and SGE construction remain in transport/rdma/memory_pool.h.
The new allocator removes the Immutable Read and Prepare SPDK allocation/free
pairs. Large external replies continue to avoid materializing an intermediate
protobuf bytes field when capacity permits, as they did before the refactor.
No additional end-to-end copy elimination is attributed to pool reuse.

The mixed-OSD test paired the current server with baseline 7a42b8d7 in a
single Soft-RoCE Raft group. Election, a 4 MiB write, byte-for-byte readback
and shutdown passed. This does not exercise online binary replacement.

## Build and regression checks

The full C++ build passed. The current worktree passed all 22 C++ test
targets listed in tests/Makefile, including test_raft_log_trim. Go CLI,
Monitor, SDK and robustness unit tests passed with `-count=1` in an offline
container using the existing module cache. The current TCP/AIO two-OSD
node launcher test passed write, graceful shutdown, restart readback and
startup rollback. A current three-OSD Soft-RoCE/AIO run also passed two
concurrent writers, Leader SIGKILL, failover readback and clean shutdown
after restarting the old Leader. These runs do not establish physical
RNIC/NVMe performance or DMA behavior.
The reference Docker CI integration still has an environment failure:
io_uring initialization returns EPERM, leaving the Monitor with no registered
OSDs. The AIO run exercises cluster behavior with a different backend.

## Shared-pool admission and progress

Constructing a queued transport descriptor does not acquire DMA slots or
WR contexts. Allocation follows scheduling. A blocked client connection
rotates to the tail of its normal or priority queue without reordering
requests on that connection.

A new non-inline client send leaves one available payload slot when its
full slot demand is smaller than the pool. Receive paths do not apply
that reserve. A request that needs the entire pool, including a one-slot
configuration, must be able to use it; it has no receive-slot guarantee.
The reserve is a local send admission check, not a separate pool or an
exclusive receive lease. Existing owners, other allocation paths and
large receive requests can still exhaust available capacity.

On receive-side exhaustion, an RPC with no posted READ can wait up to
10 ms for a payload slot, then return an inline server error. This uses
the existing wire status; the RDMA warning log distinguishes capacity
rejection from other server errors. The precheck does not increment the
DMA allocator's failure count. The one-slot Soft-RoCE/AIO concurrent
write run still encountered rejection and did not reach readback.
A separate one-slot run verified 128 KiB write/readback from a new client
after offered load stopped, without restarting an OSD; the Raft Leader
changed, so this is not evidence of same-connection or steady-state progress.
A timeout with an incomplete posted READ closes the QP instead of
replying while the peer's advertised source may still be accessed.

The three-OSD Soft-RoCE/AIO run with a two-slot payload pool per Shard
covered concurrent writes, Leader SIGKILL, failover readback, restart,
and clean shutdown. The Leader reached 8,396,800 bytes of pool occupancy
with zero allocation failures. This verifies full occupancy, not recovery
from rejected allocation or execution of the queued-reply fallback.

With send reservation enabled, `rxe-reserve-two.U6V8GNjH` passed two
concurrent 128-write streams, Leader SIGKILL, eight concurrent reads per
object, old Leader restart and clean shutdown. Before reservation, the
two-slot run `rxe-lazy-two.svhAYhr2` saw a capacity rejection. In the
one-slot `rxe-same-conn-recovery.WtHG8XK8` run, one client completed 128
writes after four confirmed rejections, but the pressure peer aborted
and the run did not reach readback. The one-slot run with both clients
retrying exhausted the bounded retry budget. None of these runs proves
sustained bidirectional fairness or physical RNIC/NVMe behavior.
In `rxe-recovery-readback.sdzsDAL8`, the Leader rejected request 11 on
Payload capacity and the recovery client logged the same request failure.
It retried on its original connection, finished all 128 writes, and a
separate client verified the final 128 KiB object byte-for-byte. The
pressure client exited with status 5 after its own capacity rejection;
this verifies recovery after finite pressure, not successful completion
of both write streams under sustained load.

RDMA READ readiness is determined by the head and tail tags, not by a
tail CQE. On a partial post the retry starts at the first unposted WR;
server timeout destroys the QP before releasing partially posted READ
destinations. Selective signaling counts successfully posted WRs after
the last signaled head and does not subtract a batch on SEND completion.
It is not a count of outstanding WRs and does not drive DMA reclamation.
`rxe-cadence-two.Xj6FeIQQ` passed the two-slot concurrent-write and
failover scenario with selective signaling enabled. The newer
`rxe-sq-errno.3n5lJZz2` run used three Soft-RoCE/AIO replicas, one Payload
Slot per Shard and an 8-WR send queue. After normalizing the sign of verbs
send errors, a 128 KiB write and eight concurrent byte-verified reads
passed and all three OSDs exited cleanly. The client read log recorded
53 ENOMEM notices. That count does not distinguish partial posts from
zero-progress posts. This run does not cover sustained bidirectional
traffic, recovery from Payload admission rejection on the same connection,
or physical hardware completion ordering.
The receive path needs an owning payload representation that can survive
protobuf decoding and retain an aligned view through BlobStore completion.
The send path needs a framing design that can advertise application-owned
slices without first copying them into an encoding slot. Both paths need
explicit accounting for DMA completion and remote access revocation. Compare
throughput, CPU utilization and tail latency against 7a42b8d7 on a physical
RNIC/NVMe host after validating byte equality and release ordering.
