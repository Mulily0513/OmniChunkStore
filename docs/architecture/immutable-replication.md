# Immutable replication and range verification

## Native Write Once (V3)

```text
JuiceFS         → NewNative SDK  → Native RPC → Immutable PG → <pool>.<pg>.native ObjectStore (V3)
                       │                          │
                       ├─ N/N direct replication ─┘
                       └─ range cache → Monitor leader → etcd high water mark
```

`NewNative` exposes typed `PutChunk(pool, data) -> NativeChunkRef`, `ReadAt`,
`StatChunk` and `DeleteChunk`. It does not expose a caller-supplied PUT ID.
`New` exposes only Mutable string-key operations. Immutable has no List API;
JuiceFS owns the logical namespace and physical references.

Applications that need to recover unpublished data can use the optional
`NativeIntentClient` interface. `PutChunkWithIntent` calls the supplied journal
callback after valid placement is resolved and before any replica PUT. It calls
it once per fresh attempt ID, including retry IDs. The callback must return
success only after durable registration. If registration fails or its outcome is
unknown, that call stops without submitting the attempt or allocating another ID.
The returned reference still requires the configured durable write protocol.

`TestNativeWriteOnceLostTCPAck` passed on an isolated 3/3 TCP/SPDK io_uring
cluster in WSL. After confirming readiness on each OSD, the fixture dropped
one reply after the server started sending it. The SDK reported the original
ID as having uncertain data and retried under a fresh ID. The test confirmed
the original bytes directly on all three replicas and read back the retry
through the SDK. This is a TCP PUT response-loss test, not an RDMA or COMMIT
response-loss test. Evidence is in `lost-ack-tcp.bP0iy8/run.log`.

Each registered attempt carries a random 128-bit identity before fanout.
`ReclaimChunkAttempt` rejects records without it and compares the journaled
pool, PG, epoch and exact placement before sending RECLAIM to all members.
For EC, placement comparison also preserves exact slot order. The application
must first fence publication in its authoritative metadata and must not reclaim
an adopted attempt. The attempt identity is not an authentication credential.

Under the per-Chunk mutation fence, each OSD persists a marker specific to
the Chunk ID and attempt identity, then releases matching payload. A missing
or foreign payload does not cause a Chunk-wide tombstone: only the named
attempt is fenced. The staged blob carries the identity even if the final
record has not been persisted. Legacy staged blobs without proof are not
deleted. Owned PUT/PREPARE/COMMIT/REPAIR check the marker, including after OSD
restart. Ordinary Delete for published references keeps its Chunk-wide
tombstone semantics. Recovery drops a journal entry only after all slots ACK.

Upgrade all OSDs before using the owned write path. Its dedicated opcodes
cannot silently become legacy writes on an older OSD. New OSDs still read
legacy records, but owned records use new format numbers; downgrading an OSD
after owned writes is not supported. Fences are retained on disk until safe
retirement is defined; they do not keep payload extents allocated after ACK.

The JuiceFS `gc --delete` CLI was verified in WSL with real TiKV metadata
and a separate three-OSD TCP/SPDK io_uring pool. A fixture registered two
owned attempts, adopted one, published a file and then was SIGKILLed. Before
GC both attempts' bytes and the journal entry were readable. After GC the
abandoned ChunkID returned NotFound, the journal entry was gone, and the
adopted chunk was unchanged. `juicefs sync` independently read back the
published file and matched all 4096 bytes. Evidence and the fixture are in
`jfs-owned-gc.s98ESW` (SDK `d4d7cb49`, JuiceFS `bd3b4a6b`). This is a 3/3
integration test, not a test of concurrent GC workers or EC GC end to end.

`test_immutable` covers a late owned PUT, repeated reclaim, a foreign owner's
same-ID payload and an injected payload I/O failure before the final record.
`TestLiveReclaimWriteAttempt` passed against three OSDs with 3/3, 3/2 and EC(2,1)
over TCP and file-backed SPDK io_uring in WSL. The live test rejects an unowned
journal entry, reads the data after a foreign reclaim, and verifies NotFound
after two reclaims of the correct attempt. A second test phase reloads the
original journal after all three OSD processes were killed after reclaim ACK
and the Monitor was restarted. The original disks start without reformatting;
each slot returns NotFound and rejects replayed owned mutations. This exercises
crash after acknowledgement, not power loss or a crash between fence
persistence and payload release.

An independent 3/3 TCP + SPDK io_uring test killed OSD 1 at the successful
fence-persistence callback, before calling payload release, using a debugger
attached only to the isolated OSD. The original request did not report success.
After restarting the same disk, the durable fence hid the abandoned data from
READ and rejected its replayed owned PUT before any cleanup retry. Retrying
reclaim succeeded; all three OSDs then rejected replays. Run
`TestLiveReclaimWriteAttempt` with `OMNISTORE_RECLAIM_TEST_INTERRUPTED=start`
while the fault injector is armed, then with `resume` and
`OMNISTORE_RECLAIM_TEST_CRASHED_OSD` using the same journal and disks. The WSL
runner and debugger trace are in the sibling cache directory
`.cache/heavy-client-v2.8AvhiK/reclaim-mid-crash.4HDTlN/`. This is process
failure after a successful flush, not a power-loss test.

A linearizable etcd read supplies the current watermark's value and revision;
the 65,536-ID reservation commits only if both that revision and the Monitor
election fence still match. No range is returned on an uncertain commit; a
committed range whose reply was lost is burned. An SDK burns the unused portion
of its cached ranges when it exits, so it never needs local disk state.

```text
Range cache empty → Monitor → CAS(high water, election revision) → durable inclusive range
Current crosses 80% → one async fetch → spare → promote when current is exhausted

Put → CRC32C once → allocate ID → hash big-endian ID to PG → parallel PUT to all N OSDs
  N durable ACKs → return the reference
  retryable failure / unknown ACK → drain replica calls → abandon ID → refresh placement
                                    → back off → allocate a different ID
  conflict / invalid request / corrupt metadata / unsupported protocol → fail, return no reference
```

Native mutation checks the local PG epoch and target OSD; the immutable PG
configuration must include that OSD. Cluster membership/protocol access is a
trusted SDK boundary. The data plane does not independently prove range ownership
or calculate the SDK's PG from the cluster map. Local conflict detection is not
a global commit or authorization proof. Native RPC must not be exposed to
untrusted clients without authentication and allocation authorization.

`process_native_chunk` carries a `fixed64` ID and explicit operation. No
string-key RPC is registered for Immutable. Auto transport may switch only on a proven pre-submission connect
failure. TCP writes at most one frame per backend call; the RDMA adapter owns
its serialized request before returning on timeout. SDK PUT does not return
while replica calls still borrow the original payload or its checksums.

V3 is the `immutable_record` SPDK Xattr: version `3`, numeric ID, PG epoch,
LIVE/DELETED state, logical size, 32 KiB CRC32C blocks (LE array, at most 512
bytes), and a trailing little-endian CRC32C covering the serialized metadata.
LocalStore receives an eight-byte big-endian object name in the only
Immutable namespace, `<pool>.<pg>.native`. Startup refuses recovery if an
Immutable PG has blobs in the old `<pool>.<pg>` namespace. The V3 record and
namespace stay unchanged; there is no migration or automatic formatting.
Mutable uses its existing namespace and recovery path.

Only ABSENT can become WRITING and then LIVE. A valid LIVE record returns
`EEXIST` (without data I/O); DELETED returns `ESTALE`; active mutations return
`EBUSY`. Staged data without a valid LIVE record is not readable and is not
eligible for another native PUT. DELETE durably installs a tombstone before
reclaiming payload, including on an absent ID. A local Delete can be retried
without losing the tombstone. An interrupted multi-replica Delete is not an
atomic global delete and may leave an older readable copy until retried.

Native PUT checks supplied CRC32C on each OSD, then retains payload write →
data Flush → LIVE metadata sync → metadata Flush → ACK. A metadata sync or
flush error fences the PG until restart. Range reads verify every affected
32 KiB block using DMA range leases and may return an attached payload.
Stat verifies metadata, not payload. Reads and Stat try eligible replicas
after absence or corruption; a failed replica is not proof of global absence.
The production Immutable data path does not use SHA-256.

A retried PUT allocates a fresh ID and recomputes placement, even when it
reuses the cached cluster map. Replica backpressure, transient transport
failures and unknown outcomes do not evict that map. Explicit route misses,
OSD-down responses and missing endpoints invalidate it; normal cache expiry
still applies.

Failed IDs and never-published ranges are never reused. This implementation
does not automatically delete abandoned objects. On timeout, lost ACK, client
exit, failed application commit, or unknown transaction outcome, physical
copies may exist; no TTL makes them safe to delete. GC needs an authoritative
upper-layer reachability decision plus a barrier against delayed publishing
and repair. The Monitor and etcd do not track per-chunk state or GC.

### Provisioning And Recovery

Before configuration sync or election, the Monitor initializes the decimal
watermark `0` and the embedded etcd cluster ID in one CAS. Initialization
requires the first MVCC revision and an empty keyspace at commit. Concurrent
Monitors reuse the winning transaction. Provision fresh etcd only alongside a
fresh storage namespace; do not attach existing OSD data to a newly created
control plane. Non-pristine etcd without an allocator identity, missing or
invalid watermarks, and mismatched cluster identities stop Monitor startup.
The benchmark uses the same provisioning path as a normal new cluster.

For snapshot restore or uncertain provenance, keep restored etcd/Monitor
endpoints **isolated before booting any Monitor accepting SDK clients**. Fence
the old cluster and stop/drain SDKs holding issued ranges before reattaching
the same storage namespace. If a trusted, external upper bound covers all
previously granted (not just successfully written) ranges, set a watermark
no lower than that bound and the restored watermark before serving. If etcd
restore assigns a new cluster ID, an operator must bind the allocator to that
ID along with the verified watermark in a single transaction while all
Monitors are offline. Without
that evidence, do not enable allocation in the restored namespace. A clone
requires a separate identity, client endpoints and storage namespace; exposing
two writers against the same physical namespace is unsafe. A rolled-back etcd
snapshot cannot tell whether its watermark is stale. Isolation and a verified
bound are mandatory external recovery steps, not an automatically detected
property of a single counter.

### JuiceFS Integration

JuiceFS stores an ordered numeric ChunkID array per physical Slice and
publishes it together with the logical metadata only after the SDK returns
durable references. COW updates publish new mappings; shared slices keep
their old mappings until their final reference is released. Physical GC
deletes by reference, not by reconstructing string keys or listing a pool.
For an unknown metadata result, do not delete references that might already
be published. Incompatible historical Omni formats are not migrated.

### Backend Durability Limits

- **Write completion** means the Bdev operation completed; **metadata sync completion** means SPDK completed the metadata write sequence, not necessarily that device cache was drained. `storage_flush` still submits the original Bdev barriers and tracks their completions via the Flush Batcher.
- **io_uring:** `spdk-uring-flush.patch` implements Bdev flush using `IORING_FSYNC_DATASYNC` and waits for the CQE. This exercises a kernel/file durability barrier; actual power-loss behavior also depends on filesystem, virtual disk, host and device cache guarantees. `spdk-uring-cq.patch` changes completion processing, not this guarantee.
- **Native NVMe:** the pinned v24.05-derived `bdev_nvme.c` advertises FLUSH but the normal FLUSH branch directly completes with success; it does not submit an NVMe FLUSH command. The ordinary BlobStore write path does not establish FUA for every data or metadata write. Two successful software barriers therefore do not establish power-loss protection for a volatile write cache. Use only a device/configuration with independently demonstrated persistence on write completion (e.g. verified disabled volatile cache or adequate power-loss protection) for that guarantee. This change does not alter the device policy, SPDK patches or barrier ordering.

### Functional Validation

Before the legacy removal, in a local WSL lab, C++ and Go unit suites, protocol and module checks, and
a three-replica TCP/SPDK io_uring integration run passed. The TCP run also
covered data recovery after stopping all OSDs and a lost write acknowledgment.

Separately, QEMU 10.2.1 using TCG inside a Docker container ran three simulated
PCIe NVMe controllers bound to `vfio-pci`, with Soft-RoCE as the data transport.
The guest used 6 GiB RAM and 4 GiB of huge pages. The OSD and its SPDK/DPDK
dependencies were built for `x86-64-v2` in an isolated build; the default
build configuration was unchanged. JuiceFS FUSE and S3 Gateway both passed
byte-for-byte checks, and the native Write Once suite passed in RDMA and Auto
modes. This is functional validation, not a physical hardware or CI result.

### Running The SDK Benchmark

Run `tests/performance/immutable/run.sh` on Linux, pointing `OMNISTORE_PERF_BIN`
at the current Monitor/OSD/CLI build. It creates a new disposable cluster with
three replicas, loopback TCP and file-backed SPDK io_uring. All data operations
use the numeric SDK API. `OMNISTORE_PERF_VERIFY=1` also runs the write-once and
restart checks. Keep the historical V2/V3 results below separate from new
measurements: they used the historical harness from `623813a1` against V2
binaries from `3056d13d` and V3 binaries from `623813a1`.

The runner accepts `OMNISTORE_IMMUTABLE_PERF_{WARMUP,DURATION,DATASET_MIB,OPS,BATCH_OPS,CONCURRENCY,REPEAT}`.
For example, set `WARMUP=10s`, `DURATION=30s`, `DATASET_MIB=512`, `OPS=1000000`,
`BATCH_OPS=256`, `CONCURRENCY=1,4,16,32,64` and `REPEAT=3` using that prefix.
Execution stops on the operation cap or the measured-time target, checked
between bounded batches. Increase `OMNISTORE_IMMUTABLE_PERF_TIMEOUT` for the
full sustained matrix; cleanup time is outside the measurement target.
The 4 MiB sequential write test is also the Write Once test: the SDK assigns
new IDs on every submission, without a random physical write-address API.

The WSL smoke comparison completed all 40 cells per version (256 MiB data,
128 samples per cell). At concurrency 16, 4 MiB sequential write throughput
was 217.3 → 228.4 MiB/s, and SDK process CPU was 2.379 → 2.068 s for the 128
operations; random writes yielded 215.9 → 240.4 MiB/s. Some read and write
cells moved in the opposite direction and short-run outliers were large.
These single-repeat numbers do not establish a statistically stable throughput
or tail-latency result. P99.9 is suppressed for fewer than 10,000 samples.

### Three-repeat WSL Comparison

Targeted C16 repeats used a 512 MiB data set, 256-operation batches, 10 s
warm-up, a 30 s target and a 300,000-operation cap. Reads hit the cap in
21.3–25.5 s; writes took 30.1–33.8 s per repeat, with 1,536–1,792 samples.
Measurements use loopback TCP and file-backed SPDK io_uring under WSL,
not physical NVMe or RDMA. The table shows medians of the three runs (not
pooled latency percentiles).

| Workload | Version | IOPS | MiB/s | SDK CPU/op | Average | P50 | P95 | P99 | P99.9 | IOPS with cleanup |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 KiB random read | V2 | 13,883 | 433.8 | 75.6 µs | 1.00 ms | 0.46 ms | 3.12 ms | 5.55 ms | 14.63 ms | 13,883 |
| 32 KiB random read | V3 | 12,411 | 387.8 | 87.1 µs | 1.11 ms | 0.48 ms | 3.53 ms | 6.20 ms | 38.88 ms | 12,411 |
| 4 MiB sequential write | V2 | 53.1 | 212.3 | 17.49 ms | 293.51 ms | 294.40 ms | 359.01 ms | 386.20 ms | insufficient samples | 38.3 |
| 4 MiB sequential write | V3 | 53.8 | 215.1 | 16.89 ms | 290.20 ms | 291.45 ms | 357.50 ms | 378.80 ms | insufficient samples | 38.4 |

Sequential write throughput and cleanup-inclusive IOPS were close;
median SDK CPU per write fell 3.5%. Summed OSD process CPU tracked roughly
three busy polling cores in both versions, not the cost of the checksum
alone. V3 random reads were 10.6% slower at C16 in this comparison. The
Bdev range-byte checks still pass, so the end-to-end regression cannot be
explained by a return to full-chunk reads. Tail latency varied widely;
the first V3 read run overlapped briefly with a test-only build, so the
tail result needs independent confirmation. The other V3 read runs also
had lower throughput than the V2 median. Do not treat this as performance
parity or extrapolate it to physical devices.
