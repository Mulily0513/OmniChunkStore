# ChunkServer DMA memory model

This page describes the current implementation. It is not a claim of full
end-to-end zero-copy.

## Immutable data-plane baseline (dcc6db44)

The following counts track logical payload copies, not metadata encoding,
CRC32C reads, SPDK/RNIC DMA, or initialization of disk padding. A logical
copy can consist of several calls over the existing RDMA segments.

```text
Write: Go caller -> replica Protobuf -> serialized Go request
       -> C++ Protobuf request -> native registered send segments
       -> RDMA READ into OSD Runtime slots -> OSD Protobuf bytes
       -> Immutable Prepare DMA lease -> SPDK BlobStore -> device

Read: device -> SPDK BlobStore -> Immutable DMA lease -> CRC32C/range
      -> OSD registered send segments -> RDMA READ into native receive segments
      -> C++ Protobuf bytes -> serialized C++ string -> C ABI allocation
      -> Go response bytes -> Go Protobuf bytes -> caller ReadAt buffer
```

| Boundary | Baseline ownership and copies |
| --- | --- |
| Go write fanout | Replicas may refer to the same immutable slice, but each RDMA call marshals its own complete request. The cgo call passes the serialized Go slice synchronously; native parses it before returning control to Go and the task owns the C++ request. |
| Native RDMA write | Native RPC encodes the C++ bytes into registered send segments. Posted source buffers remain live until the existing remote release handshake or QP teardown. |
| OSD RDMA receive | The peer pull fills registered Runtime DMA slots. `transport_data::unserialize_data` reads the segmented stream, but Protobuf materializes its `bytes` field separately. |
| Immutable Prepare | `pg::write_payload` allocates another Runtime DMA slot, copies the logical body, initializes only trailing physical padding, and holds the slot through the BlobStore callback. |
| Immutable Read | `pg::read_verified` allocates a Runtime range/large slot. BlobStore reads the checksum-covered range into it. CRC32C reads the original bytes. Large responses attach the requested subrange while small replies materialize it into Protobuf. |
| OSD RDMA reply | Encoding copies large attached bytes into registered transport segments. Under staging pressure it can first materialize them into Protobuf. A posted reply source is released only on the peer release message or after QP teardown. TCP keeps the attachment and sends segments without that encoding copy. |
| Native RDMA read | The receive segments become a C++ Protobuf response. Native then serializes it to a string and copies it into the C ABI result allocation. |
| Go read | `C.GoBytes` copies before the C allocation is freed. Go Protobuf decodes another byte slice; `ReadAt` must ultimately fill caller-owned storage. |

The existing RDMA stream uses a head and tail marker around bytes split at
fixed-size segment boundaries; remote descriptors carry an address and key,
not an independent length and destination offset per segment. A plain SGE
substitution cannot represent arbitrary metadata/payload boundaries or route
incoming payload directly to a disk-aligned offset. Any split frame must
establish both peers' support before use. It must retain the current release
ordering and register each eligible Runtime range region in the correct PD;
retaining a C++ lease alone does not make a region remotely accessible.

## Split RDMA read replies

RDMA peers exchange the `OMNIDMA` version 1 token in connection-manager
private data. A listener echoes the token only on a matching offer. Without
the token, peers continue using the original frame, including its payload
encoding copy. TCP does not use this negotiation.

For a successful response with a registered DMA attachment that fits the split
format, the server sends a fixed 32-byte header and the Protobuf metadata in
one SEND. The header identifies the logical `bytes` field and describes the
exact DMA address, length and remote key. It does not include the payload.
The Native SDK normally issues one RDMA READ into a contiguous registered
slot. Other clients and the Native slot-exhaustion fallback use segmented
registered receive contexts. Both wait for the last signaled READ CQE before
decoding and sending the release message. The server owns the source lease
through peer release or QP destruction, not through metadata SEND completion.
Replies smaller than 1 MiB retain ordinary Protobuf framing to avoid an extra
network round trip for small reads.

`omnistore_chunkserver_rdma_zero_copy_reads_total` and
`omnistore_chunkserver_rdma_zero_copy_read_bytes_total` count only split replies
for which the server received peer release. No per-request metric labels are
created.

## Split RDMA write receive

The server also accepts version 1 split request metadata for Native Chunk
RPCs. It reserves one existing Runtime DMA slot on the receive Shard, pulls
only the logical payload in one signaled RDMA READ, then passes a typed lease
through the RPC controller to the owning PG. The protobuf contains metadata
and CRC32C entries but no materialized payload. Only PUT consumes a payload
attachment. The PG checks its checksum over the original bytes and submits
the same aligned address to BlobStore, zeroing only physical tail padding.
The write callback holds the lease through SPDK completion; data Flush and
record persistence keep the original acknowledgement order. No RDMA key or
network context crosses into the PG or LocalStore.

The receive slot is bounded by the existing DMA pool and admission queues.
Exhaustion keeps the existing bounded wait; a completion error or disconnect
destroys the QP before a posted destination can be recycled. Legacy requests
still decode Protobuf bytes and copy into the PG's DMA buffer. A foreign
Shard can use the received lease for local SPDK I/O without depending on the
receive Shard's MR. A new network export checks its own PD's coverage.

## Native SDK and copy accounting

```text
PUT  Go slice -- one synchronous copy --> Native registered slot
        three independent RPCs with metadata and the same read-only source lease
        -- remote READ --> OSD Runtime DMA slot --> CRC32C --> SPDK write
        --> Flush --> persist record --> ACK; SDK waits for all three ACKs

READ SPDK read --> OSD Runtime DMA slot --> CRC32C --> requested payload view
        -- remote READ --> Native registered slot --> Go ReadLease.WithBytes
                                      or -- one copy --> caller's ReadAt buffer
```

`rpc_payload` describes a Protobuf `bytes` field by field number, logical size,
and owning reference. `from_dma` also retains the typed Runtime DMA lease and
its offset. Protobuf itself encodes metadata only on the split path. The
server does not allocate a second large RDMA or SPDK pool. The standalone
Native client has no SPDK Runtime; by default it registers eight 4 MiB client slots once
in its PD, shared by prepared PUTs and contiguous reads. This registration is
not used by any ChunkServer.

`omni_rdma_copy_payload` copies Go bytes synchronously into a Native-owned
slot. The C ABI never holds a Go pointer after returning. The SDK prepares
once per logical nonempty PUT after write-intent registration and retains
the slot across retries. Each C++ request independently owns its reference
through transmission, even if the Go context returns first. Legacy peers
can encode the same attachment in the original wire format. A TCP fallback
receives the original Go request. The Native prepare can fall back to the
bounded ordinary RPC path when no slot is available; admission precedes
Protobuf marshaling. ChunkID allocation, intent registration, CRC32C, and
three durable ACKs are unchanged.

The Native response ABI returns metadata separately from a `omni_rdma_payload`
lease. Its data is the RDMA SGE destination, not a Protobuf reconstruction.
The ABI still copies small metadata. `NativeClient` and `ReadAt` remain
source-compatible. Callers may assert `NativeLeaseClient` to use `ReadLease`;
call `Close` even for a short read that returns both a lease and `io.EOF`.
Treat the slice in `WithBytes` as read-only and do not retain it or close the
same lease from inside the callback. A delivered lease remains valid after
closing the client: QP destruction and MR deregistration end network access,
while storage stays allocated until the last lease closes. At most seven
outstanding nonempty reads can be borrowed per default client; further `ReadLease`
calls return `ErrUnavailable`. `ReadAt` can use bounded segmented decoding
when the registered slots are busy. TCP, old peers and small reads can return
a Go-backed lease with the same API and byte semantics.

| Logical CPU payload copies | Baseline | Negotiated fast path |
| --- | ---: | ---: |
| PUT preparation and encoding, three replicas, no retry | 9 × size (Go marshal, Native decode and RDMA encode per replica) | 1 × size shared across all three |
| PUT on OSDs | 6 × size (RPC decode and PG Prepare per replica) | 0 |
| Large READ on serving OSD | 1 × size (RDMA encode, plus optional staging) | 0 |
| Large READ at Native/Go boundary | 5 × size (Native decode, Native encode, ABI copy, `C.GoBytes`, Go decode into destination) | 0 for `ReadLease`; 1 × size for `ReadAt` |

Counts are the logical explicit copies on the stated paths, not a tally of
every internal Protobuf allocation or any kernel/device copy. The remaining
small-read, old-protocol, alignment and pool-capacity fallbacks are not
counted as zero-copy.

## Ownership and layout

The Runtime memory layer provides two types:

- dma_buffer is a copyable owning handle. Copies retain the same pool slot;
  the slot returns to its original pool only after the last handle is released.
- buffer_view is a bounded, non-owning range. Its owner must outlive every
  asynchronous user of the view.

dma_buffer_pool is a fixed-capacity, per-Shard large-payload pool. At startup
it reserves a NUMA-aware large SPDK DMA region per Shard and bounded smaller
regions for range reads. Each region uses an SPDK mempool of slot descriptors
with caches disabled. It never falls back to an unbounded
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
- Immutable PUT consumes a transferred DMA lease on the split receive path;
  legacy requests copy their protobuf-owned bytes into a pooled DMA buffer.
  Both clear only physical-I/O padding and retain the write buffer through the
  BlobStore completion callback.
- Immutable Read fills a pooled buffer from ObjectStore and keeps its owning
  handle attached to large responses until the transport releases it.
- RDMA Transport owns WR/SGE/network contexts separately. Its per-Shard data
  pool registers the Shard's large and range regions during construction for
  that data pool's Protection Domain. Ordinary contexts use the large region;
  an existing dma_buffer lease can be borrowed as an SGE only if the entire
  slice is covered by a registered region. The SGE uses that region's lkey
  and does not allocate another payload slot. A foreign Shard lease is not
  directly usable by a pool that did not register its region. This exact-address
  borrow path is used for negotiated split read replies. Receive and metadata contexts
  keep Transport-owned registered storage. Each distinct Protection Domain
  needs its own MR and lkey; keys are never shared across domains.
- TCP framing is unchanged. RDMA uses the original framing unless both peers
  negotiate split requests and replies.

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

### Native lease ownership at the caller boundary

With `NativeWriteLeaseClient`, `AcquireWriteBuffer` returns a writable lease
over a pre-registered Native slot. Fill it synchronously in `WithWritableBytes`;
do not retain the slice. `PutChunkLease` or `PutChunkLeaseWithIntent` seals the
initialized prefix and consumes the lease, including on a failed valid
submission. The existing allocator, intent registration, CRC32C, retries and
three durable ACKs are shared with `PutChunk`. Each replica holds a separate
transport reference to the same slot. A cancelled Go call never forces Native
operations to drop their in-flight references or re-expose writable memory.

`NativePayloadSlots` controls the single registered region (2–32 4 MiB slots,
8 by default). One slot is reserved for reads and another for writes; the
remaining slots are shared. Previously, long-lived callers could use their
direction's reserved slot. Now `NativePageLeaseClient.ReadPageLease` and
`NativeWriteBuilderClient.AcquireWriteBuilder` use only shared slots. Short
reads prefer the read reservation; packing and ordinary SDK write preparation
can use the write reservation. The SDK owns admission, does not wait for a
slot or register another region, and keeps bounded compatibility paths.
The caller can derive its long-lived page budget from `SharedReadLeaseSlots`;
JuiceFS uses half of that capacity, rounded down. This leaves a protected
short-I/O path, not a guarantee of zero-copy for every concurrent request.

`TransferableReadLease.TakeBytes` moves the read-only memory and release
responsibility to one new owner, rather than extending the lifetime of a
`WithBytes` callback slice. The owner must release the returned memory after
its last reader. Client close drains the QPs and deregisters the MR; application
leases can keep the backing allocation alive until released. The SDK metrics
distinguish writes submitted from an existing lease (`native_write_lease`)
from copied Go slices (`native_prepare_copy`); only OSD transport metrics verify
that an SDK lease used the negotiated wire fast path. `PageReadReplyTransport`
reports the transport of the successful reply, not the configured preference.
The caller can use it with `NativeBacked` and `NativeSlotUnavailable` to
distinguish TCP replies, non-split RDMA replies, and shared-slot exhaustion.

The SDK also exposes registered capacity, free/used/peak slots, live slot
owners by operation and native allocation rejections. Each slot is 4 MiB;
these counts describe Native registered memory, not Go heap or OSD DMA pool
usage. There is no allocation-wait queue: acquisition returns immediately.

TCP preserves its segmented replies and legacy requests. Legacy RDMA requests
still materialize the Protobuf field and copy into an aligned DMA slot. Legacy
RDMA replies still encode into transport storage. If no permitted MR covers a
read attachment, RDMA uses the ordinary encoding path rather than sharing a
foreign key. The Protobuf schema, TCP framing and disk format are unchanged.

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

### Split read and write: three-replica Soft-RoCE and SPDK io_uring

The combined three-replica run `soft-roce.5mLDBB` passed 4 MiB PUT and readback,
concurrent one-byte PUTs, partial reads across CRC boundaries, and held read
leases through client close. All three OSDs reported at least 4 MiB of borrowed
write payload and zero PG-copy write bytes. The server recorded 12 split read
releases totaling 15,728,849 bytes. The `rw-address-current.sZUH1z` test used
real SPDK io_uring with an error bdev and wrapped BlobStore read and write
calls. It checked the exact write address, zero padding, the SPDK read address
plus its RPC payload offset, and durability faults. The RDMA pool test checks
the exact source and destination SGE addresses, that the three write frames
share one Native source, and that neither the write source nor the read
destination is surrendered before its terminal event.

`bench-current.MOaOvk` re-ran `TestNativeWriteOnceCluster` with an assertion
that the SDK delivered nine Native read leases (including one after reuse),
checked `ReadAt` with all eight slots held, and re-ran the live deadline,
client-close and prepared-write cancellation tests with a paused peer. A
cancelled Go call did not recycle the Native source while the peer was paused.
`bench-current-to-baseline.ypqNC9` passed the cluster test against `d8d8fa3e`
OSDs; `bench-baseline-to-current.DJlWoL` verified bytes with the old SDK and
new OSDs and reported the legacy decode and copy stages. These are
point-to-point compatibility tests, not a mixed-version rolling upgrade.

`tcp-juicefs.ZC1knF` passed `TestNativeWriteOnceCluster` plus the pinned JuiceFS
`d410c07f` FUSE mount/remount and S3 Gateway put, restart, full/partial read and
delete smoke tests over TCP + SPDK io_uring on three Immutable replicas.
The S3 smoke script's range command needed a corrected line continuation;
the length, range and byte assertions were kept.

The final `BUILD_DIR=<portable-build> bash tests/unit.sh` passed all 23 listed
C++ targets, protobuf generation check, module boundaries and Go CLI,
Monitor and SDK unit tests. From `sdk/go`, `go test -count=1 -tags omnistore_rdma ./...`
also passed against the rebuilt Native library. The live suite was compiled
from `tests/integration/omnistore/sdk/go` with `-tags 'integration omnistore_rdma'`;
its performance harness is in the WSL experiment directory below.

### Comparable software experiment

The same WSL Soft-RoCE/io_uring setup used three single-Shard OSDs, the same
Immutable three-ACK policy, 4 MiB payloads, four warm-up PUT/read pairs, then
48 sequential PUTs and 96 sequential `ReadAt` calls with byte verification.
CPU time is user plus system time of the client process (including Native),
not the RNIC, kernel softirq or OSD cost. Results below are one paired run,
not a sustained-load, tail-latency or hardware benchmark.

| Measure | d8d8fa3e | Split path |
| --- | ---: | ---: |
| Logical PUT MiB/s | 134.08 | 301.23 |
| PUT client CPU ms/op | 7.227 | 2.196 |
| PUT Go allocations, bytes/op | 12,616,730 | 8,678 |
| ReadAt MiB/s | 356.07 | 660.02 |
| ReadAt client CPU ms/op | 5.215 | 1.049 |
| ReadAt Go allocations, bytes/op | 4,206,388 | 3,946 |
| Max observed OSD DMA peak, bytes | 8,396,800 | 4,198,400 |
| OSD DMA allocation failures | 0 | 0 |

The default Native slot region reserves 32 MiB per RDMA client, outside the OSD DMA
peak. Parallel software tests may reach a higher peak than this sequential
run. Raw logs and samples are in `bench-baseline.xaniQK/` and
`bench-current.MOaOvk/` under the WSL experiment directory
`.cache/immutable-zero-copy.gmviuZI6/`.

### Earlier split-read-only checkpoints

On WSL, `TestNativeWriteOnceCluster` ran with RDMA-only data listeners on
three OSDs using Soft-RoCE (`rxe0`) and SPDK io_uring backing files. It checked
the bytes of a 4 MiB object and reads crossing CRC block boundaries. The server
reported two peer-released split replies totaling 5,242,899 logical bytes
(the full 4 MiB and the 1 MiB + 19-byte partial read). Smaller responses used
the existing path. The transport unit test separately verifies address
identity for the exported DMA lease and RDMA descriptor, including a nonzero
offset. This does not measure physical NVMe or RNIC performance and does not
exercise a split write request.

The same byte checks also passed on the same Soft-RoCE/io_uring setup with the
new client and pre-split `d8d8fa3e` OSDs, exercising client fallback when the
server does not echo the version token.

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
Protection Domains. It excludes dedicated metadata and receive pools.
`immutable_payload_write{,_bytes}_total` distinguishes borrowed writes from
PG copy writes. `immutable_payload_path{,_bytes}_total` reports per-stage
RPC decode, PG Prepare, inline read, RDMA encode and staging copy volume,
plus alignment and legacy-protocol events. The latter two identify the cause
and can overlap copy stages. SDK counters `omnistore_sdk_payload_path{,_bytes}_total`
distinguish the one Native preparation copy, copy into caller storage, and
delivered Native read leases. These counters do not measure every compatibility
copy inside Protobuf; the table above explains those paths.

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

Legacy RDMA READ readiness uses head and tail tags. Split-frame READs use a
signaled last READ CQE, not legacy head and tail tags. On a partial post the retry starts at the first unposted WR;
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
Physical RNIC + NVMe testing is still needed to validate hardware DMA,
IOMMU/NUMA behavior, and throughput and CPU trends; WSL uses software RDMA
and files. JuiceFS can transfer a large `ReadPageLease` result into a short-lived
VFS Page; it retains `ReadAt` for paths needing writable buffers and copies
into ordinary Pages when admitting data to the long-lived block cache.
Kernel zero-copy is outside the scope of the Native lease design.

## TCP + SPDK io_uring boundary

TCP reuses the OSD read attachment for large responses and sends it as a
segment, avoiding an extra user-space frame assembly copy. It still uses
ordinary kernel sockets; it does not bypass the kernel or make the TCP
send/receive path zero-copy. Incoming TCP immutable writes decode a Protobuf
body and copy into the aligned PG DMA buffer. SPDK io_uring submits that
buffer without another application-side payload staging copy on the aligned
path, but the bdev uses Linux I/O, not direct SPDK PCIe NVMe access. Neither
this backend nor the TCP segment optimization warrants an end-to-end
zero-copy claim.

The three-replica TCP + io_uring run `juicefs-rdma.JWJMgU` passed FUSE,
Gateway and `TestNativeWriteOnceCluster`. OSD 0 recorded 18,878,618 logical
bytes at `pg_copy`; `rpc_decode=0` is not proof of copy-free TCP decoding,
because that counter describes stages in the RDMA payload path. The new SDK
also passed `TestNativeWriteOnceCluster` against the pre-split RDMA server
(`juicefs-rdma.bJIvCf`), with the split-only assertions disabled only for that
compatibility case.

### Small Range Split Threshold

On the three-replica WSL Soft-RoCE/uring cluster, byte-checked SDK range reads
compared the current 1 MiB threshold with an experimental 4 KiB threshold.
These are SDK range latencies in microseconds, not application or hardware
latencies. The baseline was repeated to expose run-to-run tail variation.

| Range | 1 MiB P50/P99 (two runs) | 4 KiB P50/P99 |
| ---: | ---: | ---: |
| 4 KiB | 747/992, 760/2701 | 961/2330 |
| 32 KiB | 772/994, 770/2820 | 1053/2175 |
| 64 KiB | 776/1121, 800/1345 | 1090/2625 |
| 128 KiB | 816/1210, 1000/2775 | 1233/2902 |
| 256 KiB | 1038/1642, 1278/3050 | 1543/3387 |
| 1 MiB | 1926/2386, 2205/4018 | 2367/4139 |
| 4 MiB | 6005/7577, 6519/10332 | 6418/8691 |

The smaller split threshold did not improve small-read median latency.
P99 fluctuated and both variants already use Split for large reads. Keep
1 MiB rather than adding a runtime policy based on software-RDMA results.
