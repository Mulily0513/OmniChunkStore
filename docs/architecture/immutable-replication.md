# Immutable replication and range verification

Immutable is a create-only backing store for JuiceFS COW. The existing string-key API assumes each key has one legal writer and is not reused after deletion. Legacy callers retry using the original bytes; file overwrites allocate new keys. There is no independent atomic object publication: a failed Put or Delete can leave effects on only some replicas. If two different payloads race for the same key in violation of this contract, different replicas may keep different values; no two such writes can both succeed, and neither is guaranteed to win. The [native Write Once API](#native-write-once-v3) has a separate numeric-ID contract.

## Legacy Data Path

- **Placement:** The SDK maps Chunk ID to PG and resolves the mode and three distinct members from one cached map. Unreachable members remain in the required set. The OSD validates the fixed epoch, request target and local PG. Monitor uses the existing health states: `active` means all three OSDs are up and in, `undersize` means one or two can serve reads but 3/3 writes cannot succeed, and `down` means none are eligible. These states are routing hints, not proof of local PG setup or durability.
- **Put:** The SDK computes one CRC32C array and one SHA-256 identity per Put, shared by all three concurrent sends and their retries. Each OSD validates the CRC32C once for ingress and independently binds the SHA-256 identity to those bytes. A different identity or size returns conflict; CRC32C equality is never used as identity. A matching replay still verifies the local payload and needs a successful flush before ACK. A new copy or verified same-content repair writes payload, flushes data, then syncs and flushes the local `LIVE` record. The SDK returns success only after every member ACKs.
- **Read and Stat:** Read checks every block touched by the clipped range before returning any bytes. No caller option bypasses verification. The SDK tries other replicas after corruption or absence and does not return data from a failed attempt. Stat checks local record metadata, not payload bytes. Global absence requires all three members to report absence; otherwise unavailable or corrupt remains distinguishable. Read and Stat may see a partial Put or a surviving copy during a partial Delete.
- **List:** Read one available page per PG, then merge by key as for Mutable. A fallback can select a different replica on a subsequent page. It is not a distributed snapshot, commit proof or authoritative orphan inventory.
- **Delete:** Broadcast to all three members. Each stamps a durable tombstone even for a missing ID, then reclaims and flushes payload storage while retaining the tombstone. A crash between those steps cannot revive that replica; a retry completes pending reclaim. Return success only after all three ACK. A tombstone rejects all late writes on that member; after a successful Delete this holds on every member.

## Recovery And Ownership

`pg/immutable/recovery.cc` restores the PG configuration and blob index on the original members. Blobs without a local record are incomplete, not visible, and can be completed by replay. Fresh Put is create-only. A retransmission (including unknown ACK) or an explicit replay by the owner can repair a LIVE copy only after matching the strong identity and size and finding that its local payload fails verification. This is separate from creating a new LIVE object or overwriting content. The existing wire API does not distinguish an identical second business Put from a retransmission, so both remain idempotent. There is no automatic copy-from-survivor repair. Delayed PUTs cannot bypass a tombstone or the epoch check. Once retired, an ID must only be deleted, not replayed. An abandoned ID can leave partial replicas; reclaiming them requires authoritative upper-layer GC, not age alone.

V1 supports process restarts on the same disks. Membership changes, pool deletion, permanent disk replacement, automatic rebalancing, and degraded writes are unsupported. Immutable PG configuration uses a new explicit format marker. Old configs and Decision Raft log blobs are rejected during recovery, without migration or formatting. Mutable disk and replication paths are unaffected.

A local record sync or flush error fences the affected PG until restart. This prevents a retry from treating an in-memory `LIVE` record as durable or reclaiming data before its tombstone is durable. A payload write or first flush failure cannot publish a new LIVE record. A crash between the first flush and second flush may leave a missing or recoverable LIVE record but no successful ACK; if the record survives, its payload had already passed the first barrier. A matching replay brings its own flush barrier, including after process restart. An ACK lost after the second barrier is an unknown result to the SDK, not permission to change the object. DELETED is synced and flushed before reclaim; a restart between those steps preserves the tombstone and a later DELETE can finish reclaim. These properties are conditional on the backend honoring each barrier.

## Data Path Changes

```text
Write before: SDK SHA-256 → 3 parallel replicas → SHA-256 verify → DMA write
              → flush data → sync LIVE (SHA-256) → flush metadata → replica ACK → 3/3 success
Write now:    SDK CRC32C array + SHA-256 identity → 3 parallel replicas
              → validate CRC32C and identity → padded DMA write → flush data
              → sync LIVE (v2, CRC32C array + identity) → flush metadata → replica ACK → 3/3 success

Read before: LIVE → whole-object DMA read → SHA-256 verify → slice → reply
Read now:    LIVE v2 → clip range → align out to checksum blocks → align I/O tail
             → merged BlobStore read → verify affected CRC32Cs → slice → reply
             LIVE legacy → whole-object SHA-256 verification for nonempty reads
```

Clipping uses `min(length, size - offset)` once the offset is known to be in bounds. EOF, zero requested length and an empty LIVE object return no bytes and perform no payload I/O. The legacy one-I/O-unit placeholder for a zero-size PUT remains on disk, but the array is empty and padding is not hashed. A 4 KiB aligned request covers one 32 KiB block (8×); a 28 KiB offset plus 8 KiB covers two; a 32 KiB aligned range covers itself (1×). The final block is hashed only through logical EOF. Adjacent blocks are read together; the existing LocalStore fan-out splits at physical 1 MiB cluster boundaries and waits for every child even on error. A full Chunk uses four cluster reads, not 128 checksum-sized reads. The existing 512-byte ObjectStore I/O unit is checked against the BlobStore at Immutable PG create/restore; this change does not add support for 4Kn devices to the 512-byte layout.

Range reads rent a bounded Shard-local DMA slot sized to the next tier (32 KiB through 2 MiB); larger ranges and all writes use the existing full-payload pool. Tiers add 2 MiB reservation each (14 MiB per Shard with the default full slot size), separate from the configured large-buffer budget. Reads smaller than 1 MiB return `EBUSY` if their tier is exhausted rather than borrowing a full slot. Reads of at least 1 MiB can borrow from larger tiers including the original pool under pressure. Small responses copy only the requested bytes into the reply; large responses can continue using the existing payload attachment with a retained slot. There is still one RPC-to-DMA payload copy on PUT. The staged tail write uses the DMA buffer's existing zero padding directly instead of a read-modify-write and bounce copy. Mutable continues using its original path. Runtime pool gauges include all tiers; the exported peak sums the per-tier high-water marks, not a simultaneous peak.

## Disk And Wire Compatibility

One Chunk still owns one Blob, with the 1 MiB Cluster size and existing allocation policy. No checksum bytes are stored in data clusters. Object identity is associated through the existing `name`/`pg`/`shard` Blob Xattrs. `immutable_record` is one additional Xattr value, protected by SPDK BlobStore's metadata-page CRC and page-chain validation. Record fields are:

| Field | Encoding / meaning |
| --- | --- |
| `state` (1), `size` (3), `epoch` (4) | LIVE or DELETED, logical size and PG epoch |
| `sha256` (2) | Legacy full-payload digest only; absent in v2 |
| `format` (6) | Absent/zero for legacy; `2` fixes Castagnoli CRC32C and a 32 KiB block |
| `content_sha256` (7) | 32-byte strong identity, not used on normal v2 reads |
| `crc32c_le` (8) | Consecutive little-endian uint32 values; no per-entry tags |

A 4 MiB object has 128 entries, 512 bytes (0.0122%); the maximum protobuf record is 569 bytes including a maximum-width epoch. SPDK's 4 KiB metadata page has 4072 descriptor bytes. Each Xattr is indivisible (9-byte descriptor plus key and value); multiple Xattrs may occupy multiple metadata pages without allocating any extra payload cluster. The largest storable object name is 4059 bytes for the `name` Xattr; older RPC validation admitted up to 4096 but the BlobStore could not store those extra bytes. The v2 reader rejects malformed records, unknown versions, inconsistent checksum counts, conflicting legacy and v2 fields, and a size inconsistent with the separate object-size Xattr. Empty v2 LIVE has a real SHA-256 identity and zero CRC entries; DELETED has no identity or payload checksum.

The RPC fields `checksum_format` (14) and `crc32c_le` (15) are additive. CRC32C uses the standard initial/final XOR, resets at each block and has the `123456789 → 0xe3069283` wire vector. Go uses `hash/crc32` Castagnoli; C++ uses the locked SPDK implementation with an aligned scratch for sub-word input. A legacy SDK sends only SHA-256 and a new OSD still validates it and can write a legacy record. A legacy OSD ignores the new fields, but validates SHA-256 and writes its legacy format. A v2 LIVE record deliberately omits the old digest field, so an old OSD cannot silently interpret it as legacy or overwrite it; rollback to old binaries after v2 publication is unsupported. Upgrade OSDs before switching the SDK to get the new path everywhere. Mixed replicas remain verifiable; an existing legacy LIVE is not rewritten merely because it was read or replayed successfully. No migration or formatting runs automatically.

## Backend Durability Limits

- **Write completion** means the Bdev operation completed; **metadata sync completion** means SPDK completed the metadata write sequence, not necessarily that device cache was drained. `storage_flush` still submits the original Bdev barriers and tracks their completions via the Flush Batcher.
- **io_uring:** `spdk-uring-flush.patch` implements Bdev flush using `IORING_FSYNC_DATASYNC` and waits for the CQE. This exercises a kernel/file durability barrier; actual power-loss behavior also depends on filesystem, virtual disk, host and device cache guarantees. `spdk-uring-cq.patch` changes completion processing, not this guarantee.
- **Native NVMe:** the pinned v24.05-derived `bdev_nvme.c` advertises FLUSH but the normal FLUSH branch directly completes with success; it does not submit an NVMe FLUSH command. The ordinary BlobStore write path does not establish FUA for every data or metadata write. Two successful software barriers therefore do not establish power-loss protection for a volatile write cache. Use only a device/configuration with independently demonstrated persistence on write completion (e.g. verified disabled volatile cache or adequate power-loss protection) for that guarantee. This change does not alter the device policy, SPDK patches or barrier ordering.

## JuiceFS And Verification

The current adapter uses `namespace prefix + key`; JuiceFS generates deterministic `chunks/.../<slice>_<block>_<size>` keys and can retry upload of the original bytes under the same key. It already uses COW for file updates and holds its pooled source buffer through `PutChunk`. No adapter name or retry behavior changes here. Removing the SHA-256 identity would require a retry/operation identity handshake and an owner-side rule to allocate a new ID after a definitive abandon, a visibility decision for unknown ACKs, and authoritative reclamation of partial old IDs. The robustness model also uses SHA-256 as an independent expected-content oracle, not as the data-path checksum.

Run the isolated TCP/io_uring matrix using `bash tests/performance/immutable/run.sh`; it needs built Monitor/CLI/ChunkServer binaries, Go, Python 3, `jq`, `curl`, three free cores and a scratch filesystem supporting `O_DIRECT`. It creates only new files and uses a dedicated three-replica pool. `OMNISTORE_PERF_OSD` and `OMNISTORE_PERF_BIN` select binaries; `OMNISTORE_IMMUTABLE_PERF_OPS` sets samples per workload/concurrency (default 128; use at least 1000 for a meaningful p99.9); `OMNISTORE_PERF_VERIFY=1` adds the SDK contract and SIGKILL/restart checks. Compare fresh runs using each revision's matching SDK and server. The matrix records throughput and latency; `/proc` and Prometheus snapshots are coarse run-level CPU, DMA and storage metrics. Bdev read counts in `test_immutable` measure submitted I/O, not media reads. Software fault injection and process termination are not physical power-loss tests.

### Reference run

Compared baseline `42997266` and the CRC32C candidate in the same WSL2 amd64 environment (Intel i5-13600KF, kernel `6.18.54.1-microsoft-rdma-WSL2`, Ubuntu 22.04 build image, Go 1.25.10, SPDK 24.05.1-pre). One Monitor and three TCP/io_uring OSDs used disposable sparse backing files on the WSL Linux filesystem. Both runs completed all eight workloads at concurrency 1, 4, 16, 32 and 64, with 128 samples per cell. This is a short fixed-workload comparison, not a steady-state or device qualification test. At concurrency 16:

| Workload | IOPS before → after | MiB/s before → after | p99 before → after |
| --- | ---: | ---: | ---: |
| 4 KiB random read | 875 → 34,102 | 3.4 → 133.2 | 31.12 → 0.82 ms |
| 32 KiB random read | 916 → 30,202 | 28.6 → 943.8 | 25.79 → 0.79 ms |
| 128 KiB random read | 885 → 16,045 | 110.6 → 2005.6 | 26.70 → 2.15 ms |
| 1 MiB read | 826 → 3483 | 826.2 → 3482.5 | 22.94 → 8.01 ms |
| 4 MiB sequential read | 697 → 1072 | 2786.0 → 4288.3 | 28.73 → 23.80 ms |
| 4 MiB sequential write | 174 → 165 | 696.8 → 659.2 | 113.80 → 129.73 ms |
| 4 MiB random read | 705 → 1062 | 2818.0 → 4246.9 | 33.58 → 24.39 ms |
| 4 MiB random write | 181 → 170 | 725.4 → 680.0 | 107.15 → 119.01 ms |

4 MiB sequential write throughput was 5.4% lower at concurrency 16 and 4.0% lower at concurrency 64; this run does not establish no regression. Isolated Go checksum cost was about 116 µs for 4 MiB of CRC32C versus 1.77 ms for SHA-256 (median of three), but PUT still pays for identity SHA-256. Bdev counters verified 32 KiB/one I/O for both 4 KiB and 32 KiB requests, and 4 MiB/four I/Os for a full request. Total observed logical barriers (including test seed and cleanup) were 15,474 in both runs, and Bdev flush submissions were 13,618 before and 13,721 after, averaging 1.159 ms and 1.151 ms. OSD CPU time summed over the entire run was 60.55 vs. 45.63 CPU-seconds; this includes pollers and different run lengths, not just checksum cost. The highest exported Shard DMA high-water metric was 16.02 vs. 20.64 MiB, with the v2 number summing tier peaks. Copy sizes are established from the data path, not hardware counters. No physical-device read count was collected.

Validation passed for the Go SDK, checksum vector parity, malformed records, max-name/full-array Xattr, small pool exhaustion, random and cross-boundary reads, Bdev read counts, partial I/O failure, affected-block corruption, write/flush faults, first-barrier publication, legacy replay, three-replica API contract and restart after killing all OSDs. SDK failover and all-corrupt results are covered by mocked replies; multi-replica payload corruption was not injected into this cluster. Recovery tests cover process restart of ACKed LIVE records and tombstones, not every exact crash instruction or an actual lost network ACK. In particular, exact crash injection during payload/metadata submission, immediately around metadata flush, and between a durable tombstone and reclaim remains to be added. Repeat the matrix with larger samples, gate full-write regressions and validate device-level durability and JuiceFS integration separately on native hardware; this run does not compare against Ceph/RADOS.

Future MinCopy and Chasing require a durable owner for unfinished replication and a visibility/repair contract. Future membership changes require a persisted new epoch, fencing the old configuration, and validation before a new member serves reads. V1 does not implement those mechanisms in advance.

## Native Write Once (V3)

```text
Legacy/JuiceFS  → string-key SDK  → Legacy RPC → Immutable PG → <pool>.<pg> ObjectStore (V1/V2)
Native caller   → NewNative SDK  → Native RPC → Immutable PG → <pool>.<pg>.native ObjectStore (V3)
                       │                          │
                       ├─ 3/3 direct replication ─┘
                       └─ range cache → Monitor leader → etcd high water mark
```

`NewNative` exposes typed `PutChunk(pool, data) -> NativeChunkRef`, `ReadAt`,
`StatChunk` and `DeleteChunk`. It does not expose a caller-supplied PUT ID.
The legacy `New` API remains the interface for the current JuiceFS adapter.
Native chunks are not listed by legacy List; there is no native enumeration API.

A linearizable etcd read supplies the current watermark's value and revision;
the 65,536-ID reservation commits only if both that revision and the Monitor
election fence still match. No range is returned on an uncertain commit; a
committed range whose reply was lost is burned. An SDK burns the unused portion
of its cached ranges when it exits, so it never needs local disk state.

```text
Range cache empty → Monitor → CAS(high water, election revision) → durable inclusive range
Current crosses 80% → one async fetch → spare → promote when current is exhausted

Put → CRC32C once → allocate ID → hash big-endian ID to PG → parallel PUT to three OSDs
  3 durable ACKs → return the reference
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

The new `process_native_chunk` method carries a `fixed64` ID and explicit
operation. Legacy servers do not implement it; the SDK never falls back to
legacy PUT. Auto transport may switch only on a proven pre-submission connect
failure. TCP writes at most one frame per backend call; the RDMA adapter owns
its serialized request before returning on timeout. SDK PUT does not return
while replica calls still borrow the original payload or its checksums.

V3 is the `immutable_record` SPDK Xattr: version `3`, numeric ID, PG epoch,
LIVE/DELETED state, logical size, 32 KiB CRC32C blocks (LE array, at most 512
bytes), and a trailing little-endian CRC32C covering the serialized metadata.
LocalStore receives one eight-byte big-endian object name in the **separate PG
namespace**; a legacy key containing exactly the same bytes resolves to a
different store. Startup restores the two indexes independently. An old binary
must not be used to serve a V3-bearing device: its recovery does not recognize
the native namespace. No migration or destructive format operation is needed.

Only ABSENT can become WRITING and then LIVE. A valid LIVE record returns
`EEXIST` (without data I/O); DELETED returns `ESTALE`; active mutations return
`EBUSY`. Staged data without a valid LIVE record is not readable and is not
eligible for another native PUT. DELETE durably installs a tombstone before
reclaiming payload, including on an absent ID. A local Delete can be retried
without losing the tombstone. An interrupted multi-replica Delete is not an
atomic global delete and may leave an older readable copy until retried.

Native PUT checks supplied CRC32C on each OSD, then retains payload write →
data Flush → LIVE metadata sync → metadata Flush → ACK. Native READ shares
the legacy CRC range path, including DMA range leases and attachment replies.
Native PUT/READ do not call the legacy SHA-256 identity or read verifier.
Legacy SHA-256 remains necessary for string-key replay and V1 reads. Native
repair, if added, must be distinct from PUT and independently enforce the
immutable identity, current epoch, and durable tombstones.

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

The key `/config/chunk_id/high_watermark` is absent by default. To enable
native writes on an independently verified, never-enabled cluster, an operator
initializes the decimal value `0` with an etcd transaction conditioned on
`create_revision(key) == 0`, against the cluster's private management endpoint.
Do not use an unconditional `put` or use key absence alone as evidence that
the cluster is new. The benchmark runner uses this CAS only on its own newly
created disposable etcd data directory.

For snapshot restore or uncertain provenance, keep restored etcd/Monitor
endpoints **isolated before booting any Monitor accepting SDK clients**. Fence
the old cluster and stop/drain SDKs holding issued ranges before reattaching
the same storage namespace. If a trusted, external upper bound covers all
previously granted (not just successfully written) ranges, set a watermark
no lower than that bound and the restored watermark before serving. Without
that evidence, do not enable allocation in the restored namespace. A clone
requires a separate identity, client endpoints and storage namespace; exposing
two writers against the same physical namespace is unsafe. A rolled-back etcd
snapshot cannot tell whether its watermark is stale. Isolation and a verified
bound are mandatory external recovery steps, not an automatically detected
property of a single counter.

### Future JuiceFS Adapter

The current adapter remains on deterministic legacy keys. A future adapter can
allocate a new native reference for each physical chunk and publish an ordered,
versioned vector of `(pool, chunk ID, offset, length)` in a Slice-level mapping
with the JuiceFS logical metadata transaction. Do not store one additional TiKV
key per chunk. COW updates publish new mappings, preserving old mappings until
snapshots/readers and JuiceFS GC permit reclamation. If metadata commit is
unknown, resolve it by re-reading authoritative metadata before reclaiming any
new references. A future packed chunk can use the same reference plus a byte
range; this does not require implementing packing in this change.

### Functional Validation

In a local WSL lab, C++ and Go unit suites, protocol and module checks, and
a three-replica TCP/SPDK io_uring integration run passed. The TCP run also
covered data recovery after stopping all OSDs and a lost write acknowledgment.

Separately, QEMU 10.2.1 using TCG inside a Docker container ran three simulated
PCIe NVMe controllers bound to `vfio-pci`, with Soft-RoCE as the data transport.
The guest used 6 GiB RAM and 4 GiB of huge pages. The OSD and its SPDK/DPDK
dependencies were built for `x86-64-v2` in an isolated build; the default
build configuration was unchanged. JuiceFS FUSE and S3 Gateway both passed
byte-for-byte checks, and the native Write Once suite passed in RDMA and Auto
modes. This is functional validation, not a physical hardware or CI result.

### Reproducing The Comparison

Build the V2 baseline from `3056d13d` and V3 in separate directories. Run
`tests/performance/immutable/run.sh` twice from the V3 checkout, pointing
`OMNISTORE_PERF_BIN` at the respective Monitor/OSD/CLI build. Select V2 with
`OMNISTORE_IMMUTABLE_PERF_NATIVE=0` and V3 with `=1`. This uses the same Go
harness, TCP backend, three replicas, and file-backed SPDK io_uring in both
runs; the V2 run exercises the unchanged legacy SDK API. Do not reuse the
disposable OSD images or Monitor data directory.

The runner accepts `OMNISTORE_IMMUTABLE_PERF_{WARMUP,DURATION,DATASET_MIB,OPS,BATCH_OPS,CONCURRENCY,REPEAT}`.
For example, set `WARMUP=10s`, `DURATION=30s`, `DATASET_MIB=512`, `OPS=1000000`,
`BATCH_OPS=256`, `CONCURRENCY=1,4,16,32,64` and `REPEAT=3` using that prefix.
Execution stops on the operation cap or the measured-time target, checked
between bounded batches. Increase `OMNISTORE_IMMUTABLE_PERF_TIMEOUT` for the
full sustained matrix; cleanup time is outside the measurement target.
The write “random” case permutes logical submissions; native allocation is
always monotonic and does not provide a random physical write-address API.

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
