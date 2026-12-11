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
environment teardown. If a pool still has outstanding handles, its shared
state deliberately keeps the DMA region alive rather than freeing memory that
may still be referenced.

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

The full C++ build and all 21 C++ test targets listed in tests/Makefile
passed. The Go CLI, Monitor packages listed in the unit-test target, SDK
and robustness unit tests also passed. The TCP/AIO two-OSD integration
covered write, graceful shutdown, restart readback and startup rollback.
The reference Docker CI integration still has an environment failure:
io_uring initialization returns EPERM, leaving the Monitor with no registered
OSDs. The AIO run exercises cluster behavior with a different backend.

## Next steps for end-to-end zero-copy

The receive path needs an owning payload representation that can survive
protobuf decoding and retain an aligned view through BlobStore completion.
The send path needs a framing design that can advertise application-owned
slices without first copying them into an encoding slot. Both paths need
explicit accounting for DMA completion and remote access revocation. Compare
throughput, CPU utilization and tail latency against 7a42b8d7 on a physical
RNIC/NVMe host after validating byte equality and release ordering.
