# Immutable replication and range verification

Immutable is a create-only backing store for JuiceFS COW. Each Chunk ID is globally unique, has one legal writer and never gets reused. Retry using the original bytes. File overwrites allocate new IDs. There is no independent atomic object publication: a failed Put or Delete can leave effects on only some replicas. If two different payloads race for the same ID in violation of this contract, different replicas may keep different values; no two such writes can both succeed, and neither is guaranteed to win.

## Data Path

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
