# Immutable heavyweight client upgrade

## Baseline: `5cd2c8f6`

| Component | Authority and lifecycle |
| --- | --- |
| Native SDK | Owns logical request cancellation, ChunkID allocation, per-attempt placement, caller-supplied intent registration, and returned leases. A Put borrows the caller's data until all sends finish. |
| Immutable SDK | Owns checksums, first-success replica reads, and concurrent writes/deletes that require all three durable ACKs. A retry allocates a fresh ID; an uncertain send is not treated as unsent. |
| Routing | Owns cached per-pool ClusterMap snapshots and Mutable leader decisions. Cache invalidation fences in-flight refresh; placement includes each legal member even if it has no usable endpoint. |
| Transport | Owns endpoint calls, RDMA payload registration and completion, and TCP fallback. It must not own replica order or durability decisions. |
| Monitor | Owns authoritative Pool, PG and OSD topology plus persistent ChunkID ranges. The current Immutable membership is fixed; health state is not a write quorum. |
| Immutable PG | Validates identity, local membership, epoch, and checksums; flushes data before the LIVE record and persists DELETED before releasing data clusters. A tombstone blocks late writes. |
| LocalStore | Owns blob and metadata durability. Local restart recovers object indexes; it is not a distributed repair protocol. |
| JuiceFS | Registers write identity and placement before send and publishes successful refs through its own COW metadata. GC fences publication before conditionally reclaiming attempts; entries without durable ownership proof are retained. Page leases are transferred to cache owners when supported. |

## Implementation gates

1. Separate native SDK assembly, read, write/reclaim, and lease code without wire changes. Compare SDK tests against the exact baseline archive.
2. Add SDK-local health and replica scheduling to existing read entrances. Retain sequential fallback and never count application errors as failed transport.
3. Add bounded Backup Read and SLA options. The race must use independent receive leases; only the elected result may copy into a caller destination. Drain or release the loser before destroying transport resources.
4. Carry an explicit Pool replication policy through Monitor, Placement, SDK, OSD, and intent recovery. Keep old pools at 3/3; leave W<N disabled until the next gate.
5. Design and implement durable commit evidence plus bounded server repair, including delete fencing and placement transitions, before enabling early ACK. A local LIVE record or two transient client ACKs alone cannot prove global commit. Preserve Non-stop Write intent recovery across SDK failure.
6. Add versioned EC layout, complete-fragment commit, range reconstruction, and server-side recovery without changing the logical ChunkID API. Reject unsupported policies rather than falling back to replication.
7. Verify faults, Mutable and JuiceFS compatibility, DMA ownership, metrics and performance; document hardware limitations separately from simulations.

The gates are ordered dependencies, not a claim that later features are available.

## Current module boundaries

| Module | Owns | Does not own |
| --- | --- | --- |
| `sdk/go` | Public APIs, client lifetime, operation budgets and intent callbacks; assembly in `native.go`, read/write/lease entry points in `native_*.go` | Authoritative membership, publication or on-disk state |
| `internal/routing` and `internal/health` | Placement snapshot and Mutable leader cache; per-client load, latency and failure observations | Routing health never changes placement or ACK counts |
| `internal/immutable` and `internal/ec` | Write Once allocation and operation policies, backup reads, replica fan-out, EC coding and fragment layout | Device I/O and DMA completion |
| `internal/mutable` | Mutable request policy using existing leader routing | Immutable placement and quorum decisions |
| `internal/transport`, `internal/protocol` and `internal/status` | Calls and transport-specific lifetimes; message schemas and shared status definitions | Publication, retry with new chunk identity or replica selection |
| Monitor and etcd | Authoritative cluster maps, redundancy strategy and persisted allocation ranges | Per-chunk data, commit evidence or a repair inventory |
| Immutable PG, owner Shard and LocalStore | PG validates identity and transitions; the Shard owns bounded repair scheduling; LocalStore persists records and data | None may publish a JuiceFS reference or silently change PG membership |

An ACK proves the required local durability transition, not filesystem visibility.
JuiceFS records the attempt before sending and owns publication; if a response
is ambiguous, retry uses a different ChunkID, and GC needs proof that the old
attempt can no longer publish. Neither SDK health nor repair events are inputs
to changing an existing pool's durability policy.

## SDK read scheduling (P0)

Each native client tracks OSD access quality independently. Read and Stat choose
from the request's own placement snapshot. Normal reads choose one replica;
retry attempts use other legal replicas. A caller deadline, cancellation,
business result, or corruption does not count as an OSD transport failure.
A cooled replica can receive one demand-driven recovery probe; latency samples
expire so a previously slow healthy replica can be sampled again. If all usable
replicas are skipped, a read can try one fallback, limited to one concurrent
fallback per isolated OSD. Skipped replicas cannot prove global absence.
Inactive health entries expire without a periodic background worker. Health
does not remove any member from the write fan-out or change the 3/3 ACK rule.

`omnistore_sdk_replica_read_attempts_total{role}` counts admitted replica
Read and Stat attempts. `initial` is the first admitted target for a placement
snapshot; `backup` is speculative work; `failover` is a subsequent serial
attempt after failure. Health-skipped candidates, EC fragment requests, and
retries within one transport call are not counted. The three fixed roles do
not add per-OSD or per-ChunkID time series.

Verified in personal WSL: all Go SDK tests and race tests for `internal/health`
and `internal/immutable`. No cluster or hardware performance claim is made here.

## Backup Read and request budgets (P1)

`Config.BackupRead.Inflight` opts native data reads into a bounded speculative
race. `Delay` is fixed when nonzero; otherwise it is twice the primary's latency
EWMA, with a 2 ms minimum. At most one speculative request is launched, and
`PerOSD` caps speculative requests to each OSD. If admission fails, the request
uses ordinary sequential failover. An unsuccessful race also continues through
the untried replicas without resending either participant.

Each participant owns a separate reply. After OSD checksum verification, only
the winner may copy into `ReadAt` storage or transfer a lease. The coordinator
cancels the loser without waiting for it on the caller's path; budgets remain
reserved until late replies are released. RDMA speculative workers wait for
completion cleanup before releasing their budgets. Native client shutdown
cancels logical requests, joins speculative workers, then closes the transport.
With Backup Read disabled there is no speculative receive or extra copy.

`Config.NativeRequestTimeout` is a deadline for the entire logical operation;
`RequestTimeout` is still the transport setting. Native reads and Stat use the
same bounded `MaxRetries` budget as writes and deletes for transient failures.
Route misses invalidate cached placement; a definitive NotFound ends the read.
Only the first speculative attempt can launch a backup. An earlier caller
deadline takes precedence.

Verified in personal WSL: Go SDK race suite, TCP socket test for a late losing
reply and immediate destination reuse, and RDMA-enabled SDK build/unit tests.
The delayed DMA unit test uses synthetic leases. A separate three-OSD live
test used a 200 ms process pause on the primary. On both TCP and Soft-RoCE,
one backup won each of three reads, returning the original 4 MiB payload and
leaving the caller's reused buffer intact after the primary resumed. See the
live Backup Read evidence in [tests/README.md](../../tests/README.md). This
controlled fault is not a production latency distribution and does not change
the Pool durability policy.

## Versioned all-ACK replication (P1)

The Monitor stores an immutable pool policy `(version=1, N, W=N)` and sends it
once per pool map. The CLI accepts `--pg-size 1`, `2` or `3` for Immutable.
Missing policies mean legacy 3/3 only. Placement requires distinct OSDs in the
configured failure domains. Both SDK and OSD control plane check advertised
membership size before using it; a missing or failed endpoint never lowers W.
Version 1 rejects W<N; only the explicit version-2 3/2 policy below allows
early acknowledgement. Membership remains fixed.

The OSD persists only the local PG member set plus its existing epoch, using
config format 2 for one- and two-member PGs. Three-member PGs and all Chunk
records retain their existing format. Deploy updated Monitor, OSDs and clients
before creating smaller pools; older components cannot serve the new policies.
Intent records retain the public three-slot array and use trailing zeros for
smaller sets. Reclaim checks the exact original set; JuiceFS packing journals
need the matching validation update before using smaller pools.

Verified in personal WSL: CLI and Monitor tests, SDK race tests, C++ config and
control plane tests, protocol regeneration with byte comparison, and a real
three-OSD TCP/SPDK io_uring cluster. For 1/1, 2/2 and 3/3 the cluster verified
direct payload readback from every member, stale epoch rejection, SDK read,
delete and absence. The matching JuiceFS journal and storage package tests
passed. The same public-API checks also passed on a three-OSD Soft-RoCE cluster.
Both runs used file-backed SPDK io_uring; neither was a physical NVMe test.

```mermaid
sequenceDiagram
    participant Upper as JuiceFS or native caller
    participant SDK as Native SDK
    participant Monitor
    participant OSD as Legal replicas
    Upper->>SDK: Put a new ChunkID with intent
    SDK->>Monitor: Get placement on cache miss
    Monitor-->>SDK: N/N policy and membership
    SDK->>Upper: Register write attempt before send
    SDK->>OSD: Send the same payload to N distinct replicas
    OSD-->>SDK: ACK after local data and metadata are durable
    SDK-->>Upper: Return reference only after all N ACKs
    Upper->>SDK: Read a published reference
    SDK->>OSD: Read from the best eligible replica
    alt Failed or invalid reply
        SDK->>OSD: Try another legal replica
    end
    OSD-->>SDK: Checksum-verified bytes from a valid replica
    SDK-->>Upper: Return bytes or transfer a read lease
```

An all-ACK pool has no distributed publish record. Individual replicas may
contain a readable copy before the logical Put succeeds. JuiceFS metadata,
not SDK replica selection, decides which reference is visible to filesystem
readers.

## Versioned quorum replication (P1)

The old Decision Raft repair queue cannot be reused directly: it discovers
work from the old object decision state, while the native Write Once path has
only local LIVE/DELETED state. W=2 needs both a durable commit decision and a
discovery mechanism. Keeping a list of missing targets only in the SDK cannot
provide either guarantee after the SDK exits.

The candidate is an OSD-local prepare/commit protocol for a new pool policy
version. Under the existing trusted SDK and unique-ID assumptions:

1. PREPARE durably stores payload, checksums and identity but remains invisible
   to ordinary reads. It is bound to `(pool, PG, epoch, ChunkID, content)`.
2. After two distinct durable PREPARE acknowledgements, the SDK delivers their
   commit evidence to those two nodes. COMMIT verifies the configured members
   and the local prepared identity and durably transitions to COMMITTED. A
   successful Put requires durable COMMIT acknowledgements from both nodes.
3. A valid COMMITTED source owns the repair obligation. After restart an OSD
   must enumerate committed records and discover missing members, independently
   of an in-memory SDK queue. The same content can be re-prepared and committed
   on missing members. Scan, transfer and retry budgets must all be bounded.
4. DELETE still requires all configured members. Each installs a durable local
   tombstone through the same per-chunk mutation fence used by commit and
   repair. Successful deletion therefore fences every repair destination; an
   interrupted delete remains non-atomic and must be retried to completion.
5. The placement epoch and membership must be stable until retirement and
   transfer of commit evidence and tombstones have their own verified barrier.
   Remapping cannot silently substitute a node in existing commit evidence.

The fixed-placement guard runs at the Monitor's durable PG-map update. It
rejects ordinary changes to the ordered members, shard or PG IDs; OSD
availability still updates the PG health and map revision. The Monitor rejects Mutable
remap metadata on reload, and both SDK and OSD reject it on receipt even if
the remap bit is absent. The Monitor module, SDK module and C++ control-plane
regression tests cover these rejection paths and valid health-map handling.

Immutable PG maps carry a placement epoch separate from the health-map
revision. New and legacy fixed placements both publish epoch 1. The SDK binds
native RPCs and write intents to that epoch, rejects mixed-epoch targets and
refuses reclaim through a different epoch. The planned replacement path
advances the epoch only after these durable steps:

1. Record a transition in the Monitor with the old and proposed ordered
   layouts and a new epoch. Fence mutations and repair on the old layout and
   drain in-flight work. A Monitor restart must resume the recorded phase.
2. Transfer and reconcile checksummed data or slot-correct fragments,
   commit evidence, DELETE tombstones and per-attempt reclaim fences. A
   COMMITTED record alone does not prove JuiceFS published the ChunkID;
   a replayed old intent must still be fenced after the change.
3. Require durable acknowledgements for the transferred state and a durable
   retirement barrier for the old configuration before publishing the new
   epoch. Old SDK requests must then fail without modifying either layout.
   A missing member cannot be treated as retired merely because its OSD is
   marked OUT. Permanent loss needs a separate recovery proof that covers
   tombstones and reclaimed attempts, not just reconstructable payloads.

The source PG's one-way seal is a local primitive for the first step. It
rejects new native I/O and repair, drains admitted work, then syncs and
flushes a seal bit on the PG's configuration blob before acknowledging it.
An older OSD binary rejects the sealed format; a current OSD restores it
without reopening native I/O. A failed sync or flush never acknowledges the
seal and leaves the running PG fenced while the same seal is retried. The
seal neither transfers records nor advances the placement epoch.

The Monitor stores an immutable transition candidate in the same fenced
etcd transaction as the PG configuration. It validates target width,
shard availability and failure domains before staging. Initial placement and
migration use the same topology scope: `defaultroot` means the whole cluster
when no bucket by that name is configured. A configured root never falls back
to other OSDs when all its descendants are unavailable. The source is the
unchanged active layout, and each seal acknowledgement must match its
epoch, shard, ordered members and reporting OSD. Progress is monotonic and
survives Monitor leader replacement. Seal evidence by itself cannot publish
the target layout. A staged transition asks only its source OSDs to seal via
the fenced management desired-state snapshot. The OSD uses the existing
shard route and checks the ordered members before sealing. Only a durable
seal reports its epoch; an ordinary fault freeze is not evidence. The
transition starter remains internal. The lab invokes it inside the fenced
Monitor leader without adding a production RPC or CLI command.

The sealed source can stream one record at a time on its owner shard. The
scan retains source-epoch records and certificates, including prepared EC
fragments, and exports tombstones and per-attempt reclaim fences separately.
It checks metadata, certificate membership and payload checksums before
returning an entry. A failure does not advance the cursor, and the cursor is
valid only for that in-memory PG instance. After OSD restart, a transfer must
start a new scan and replay into an idempotent receiver; it must not reuse a
cursor or assume the same hash-table order. This is a local source primitive,
not a remote transfer or a proof that a target has installed the data.

The merge step works on one ChunkID after complete scans have established
which source slots lack a record. It validates the source epoch, ordered
members, certificate and bytes. A tombstone wins across sources; a reclaim
fence suppresses only the matching attempt and must also be carried to the
new layout. Prepared records alone cannot become committed. A compatible
prepared EC fragment may help reconstruct a committed chunk, but the result
must match the original logical digest before it can be installed. The
merged result borrows the verified source evidence; it does not mint a
target-epoch certificate or count an installation acknowledgement. Only a
complete verified transfer can make the new layout visible.

An OSD that belongs to both placements keeps the sealed source and staged
target in separate durable partitions. The source retains the existing
`pool.pg` partition and `pool.pg.native` object namespace; staging uses
`pool.pg.epoch.E` and `pool.pg.epoch.E.native` for target epoch `E`. Recovery
requires the staging bit and epoch in the config to match the partition name.
The owner shard restores staged partitions outside the serving PG registry;
they cannot accept native requests, run ordinary repair, or act as sealed
sources. A staged config is not evidence that any Chunk has been installed
or that the target is safe to publish.

The local target receiver installs one ChunkID at a time on its owner shard.
It reruns the merge over the sealed source evidence, checks the predecessor
epoch and layout, and reads the relevant attempt fences from the local staging
namespace before applying the merged decision. It flushes data before the checksummed
installation record, which carries the unchanged source witness and CRCs of
the target bytes. EC installs the fragment for the target's ordered slot
only after verifying the source logical digest. Tombstones and attempt
fences are durable before releasing data clusters. A failed metadata sync or
flush does not allow readback of the unconfirmed record, and the same
installation can retry and synchronize it. After restart a bounded replay
can verify local bytes and re-acknowledge the same installation. None of
these per-Chunk acknowledgements prove source scan completeness or activate
the PG; the cross-OSD transfer and activation barrier are still required.

The target transfer state machine uses two metadata-only sweeps of every
sealed source. The first installs all reclaim keys before the second can
fetch a payload. A recovered reclaim key without its value is exported
conservatively as a fence, matching the native rejection of that attempt.
The second sweep point-reads each discovered ChunkID from every source, so
an absent record is not inferred from cursor order or from a timeout. The
target reconciles no more than one chunk's replica/fragment set at a time.
Replays may reinstall a key seen on multiple sources, but never require a
PG-wide set of seen IDs. An ambiguous source or target step stops the
transfer; recovery starts both sweeps again with fresh cursors. Completion
requires reaching the end of the second sweep on every source after all
installations have acknowledged.

The peer RPC carries source OSD, shard, PG, both epochs and a replay ID.
The source only serves a sealed PG with an explicitly installed matching
permit and target membership. It keeps one cursor per authorized target,
requires the expected sweep and ordinal, and rejects a cursor from an old
replay rather than silently skipping an entry. A target restarts with a new
replay ID if a response is lost after the source advanced. The permit and
cursor are not persisted with blob data; a restarted source must receive
the management authorization again. The RPC and target adapter are tested
with a local Protobuf channel that drops a successful scan reply.

The Monitor generates the permit in the fenced etcd transaction that records
the last source seal. A successor Monitor reloads the same permit instead of
issuing a new one. Only participating OSDs receive migration work through
the management desired-state envelope; public PG maps keep the active
membership and omit the permit. A source only installs the grant after the
local durable seal operation succeeds. The control plane stages target-only
placements directly and stages retained members after their seal and grant.
An uncertain target configuration flush is retried on the same open blob
before scheduling any replay. The owner shard runs one transfer step at a
time using its existing peer connections and local export for a retained
member. A failed replay starts both sweeps again with a fresh cursor token.
Desired-state acknowledgement means staging was scheduled, not that it
finished. After both sweeps and all installation acknowledgements, the target
syncs and flushes a versioned completion marker on its configuration blob.
The marker holds a digest of the ordered predecessor and target configurations
and the permit, not the permit itself. Recovery accepts it only for the same
authorized transition and can skip replay without reaching the sources. A
failed flush does not publish completion in memory. The OSD reports the
validated completion as a separate observation from its serving or sealed
source layout. The Monitor checks the reporting target, shard, epoch and
ordered target members, then records each acknowledgement in fenced etcd
metadata without changing the published PG map or activating the target.

The source retirement primitive stops new exports, drains the in-flight
payload read, and syncs and flushes a versioned marker tied to the same
successor layout and permit. Pending retirement rejects export even on
flush failure. On restart a durable marker prevents reopening export and
allows only the identical retirement to acknowledge. Retirement leaves the
old data namespace intact. The last target acknowledgement changes the
management revision so the Monitor requests retirement from source members
only. The Monitor persists retirement acknowledgements independently of seal
or completion, after matching the frozen source's shard, epoch and ordered
members. Only a fully retired source set authorizes target activation.

The local activation operation validates the durable completion marker
against the predecessor and permit, then syncs and flushes activation in the
target configuration. It keeps the same epoch-qualified namespace. For
installed data, the activated PG projects a `MIGRATED` record with the
target epoch, local fragment slot and bytes' checksums. It does not mint a
prepare certificate or overwrite the installation witness. A current-epoch
native tombstone takes precedence over that witness. A later sealed export
can carry migrated data only from an activated placement, not the initial
one. The activation command only opens an existing staged namespace with the
exact completion proof; it never creates an empty target. The Monitor records
activation acknowledgements durably and independently of transfer completion.
Targets can report again after restart by checking the same proof. The Shard
can select a published activated namespace by exact epoch, ordered membership
and policy, without creating missing data. It can only displace a durably
retired predecessor, and keeps that namespace on disk. Reconciliation uses the
same selection after restart. The final target activation acknowledgement
atomically advances the epoch and ordered layout in fenced etcd, updates
the PG and pool map versions, and removes the completed transition. A stale
Monitor cannot publish; a retry after failover resumes from durable evidence.

An operator stages a planned transition with:

```sh
omnistorectl --monitor MONITOR pg migrate POOL_ID PG_ID SOURCE_EPOCH TARGET_OSD [TARGET_OSD...]
```

Read the current members and `placement_epoch` with `pg list --output json`
first. Target order is significant, especially for EC fragment slots. The
Monitor rejects a stale source epoch, a conflicting in-flight transition,
and a placement that cannot satisfy source sealing or the pool's failure
domains. A successful command only acknowledges staging. Check the published
epoch and ordered membership with `pg list` before treating it as complete.
An identical request can be retried while it is staged; if the epoch has
already advanced, verify the published placement rather than retrying the
old request. Use the same trusted control-plane network as other Monitor
administrative commands. This is not a lost-disk replacement command.

Activated PGs index migrated data for the existing bounded repair scan. A
replica verifies the local payload before sending it; EC repair reconstructs
and checks the whole-chunk identity before writing the destination slot.
Migrated repair uses the target's durable completion digest, not a newly
minted write certificate. The receiver compares that digest to its own under
the existing trusted OSD RPC boundary, checks epoch, identity and checksum,
and serializes the write with delete and reclaim. The digest is a placement
fence, not a per-chunk attestation or a replacement for transport security.
Repaired records recover as `MIGRATED` only under the activated configuration.

In a four-OSD WSL TCP + SPDK `io_uring` lab, pausing the new replica and
killing the Monitor during migration left the original placement published.
After restarting the Monitor and resuming the replica, the target layout
published; a warm SDK read the original bytes, saw the deletion and could
write and delete new chunks even after all four OSDs restarted. The EC(2,1)
lab also corrupted a known fragment on the stopped target disk. A direct
request to that OSD rejected the checksum mismatch, then returned the
reconstructed fragment after background repair and again after restart.
The target also rejected requests carrying the old epoch. The same targeted
corruption and restart checks passed with Replication(3,3) and
Replication(3,2), including a down but still in OSD recorded in the Monitor
map before restart. A separate 3/3 run moved `[1,2,3]` to `[1,2,4]` and back
to `[1,2,3]` at epochs 1, 2 and 3. The same SDK checked the bytes, tombstone
and new writes and deletes after each publication and after all OSDs restarted.
The production CLI repeated this test over TCP and SPDK `io_uring`, rejected
an incorrect source epoch, and verified data and tombstones with the same SDK
after restarting the Monitor and all four OSDs. With those same Monitor, CLI
and OSD binaries, a separate three-OSD run passed the Mutable full and
cross-BlobStore unaligned read/modify/write checks, plus Immutable concurrent
Write Once and byte-for-byte reads before and after restarting all three OSDs.

The same planned replacement and corruption check passed for EC(4,2) with
seven test OSDs and EC(8,2) with eleven on WSL TCP + SPDK `io_uring`. The
new OSD first rejected a corrupted fragment, then returned the original
encoded bytes with the original slot index after repair and after all OSDs
and the Monitor restarted. Direct RPCs checked the replacement OSD rather
than relying on SDK fallback. This verifies payload corruption and planned
replacement, not recovery from permanent loss before source retirement.

Heartbeat timestamps are volatile. A Monitor restart preserves a down OSD's
persisted in/out membership and starts one normal auto-out grace interval
for it. That grace does not mark the OSD up; fresh heartbeats are required.

On `da5a7d2d`, JuiceFS `bd3b4a6b` passed FUSE and S3 Gateway against an
Immutable 3/3 pool on both TCP + SPDK `io_uring` and Soft-RoCE + SPDK NVMe
with emulated QEMU NVMe devices. Neither result measures physical NIC or
NVMe performance.
Both backends also passed with the Monitor heartbeat restore fix applied.

This adds a durability round trip but avoids placing every Chunk on the Monitor
hot path. Prepare and COMMIT both need idempotent outcome handling; a lost
response can leave a committed but unpublished orphan. JuiceFS remains the
authority for whether to publish or reclaim such an ID. GC must fence future
publication and write tombstones; expiry alone cannot prove an orphan.
No early return may borrow the caller's memory: the foreground must drain its
payload borrowers or transfer independently owned registered buffers.

The local OSD state machine now has the versioned quorum record and explicit
PREPARE/COMMIT operations. COMMIT checks two distinct configured OSD IDs
and matches the prepared size/checksum vector. The IDs are assertions from
the existing trusted SDK/repair boundary, not cryptographic receipts. Old
all-ACK pools reject the new operations and retain their disk format. A failed
commit metadata flush freezes the PG rather than returning an ACK. The
SPDK io_uring fault fixture verifies local visibility, duplicate commits,
invalid evidence, tombstone fencing and commit flush failure.

The receiving OSD also accepts REPAIR on a quorum PG. It validates the
epoch, target, evidence and payload checksum, then durably installs a
missing copy or promotes a matching PREPARED copy. A staged payload with no
record can be overwritten; a tombstone or conflicting identity cannot.
The SPDK io_uring fixture covers retry, staged-write recovery and the delete
fence. This receiver fixture does not verify discovery, autonomous sending
or repair of a corrupted COMMITTED copy.

The same fixture verifies the delete-first race on a repaired quorum
replica. While local DELETE is still in flight, a valid REPAIR for the same
ChunkID is rejected as busy. After the durable DELETE completes, replay is
rejected as stale, STAT returns NotFound and the repair index excludes the
deleted Chunk. The full fixture and its same-disk restore pass both completed
in WSL (`delete-repair.iN4OZf`). This tests the receiving mutation fence,
not all message orderings of a distributed delete.

Quorum PGs derive a local repair-source index from COMMITTED records and
update it after durable metadata completion. The index is not persistent:
recovery rebuilds it from the same xattrs that authorize local reads. The
sender can advance an exclusive ChunkID cursor without rescanning the hash
table for each candidate. The index costs one ordered entry per locally
committed chunk and is not maintained for all-ACK pools. Source reads verify
the full payload and transfer ownership of the DMA lease; they exclude
PREPARED records and tombstones. A two-process SPDK io_uring fixture with
the same disk checks index reconstruction and verified reads after reopening.

The owner Shard schedules repair without a worker thread. A Shard has at
most one repair in flight and starts at most one every 100 ms. Its round-robin
PG cursor accounts for at most 16 registry entries per tick. The sender
reuses the OSD Map's connection cache, probes the peer with STAT, and sends
REPAIR with a verified, owned DMA payload only for an absent result. The
receiver serializes REPAIR against tombstone mutations. Shutdown stops the
poller and drains the active repair before closing its source PG. A local
SPDK fixture exercised sender and receiver across an in-process RPC channel;
this is not a multi-OSD TCP or RDMA test. A successful STAT does not verify
target payload integrity, so this path does not yet scrub corrupt copies.

The SDK write coordinator now supports the quorum path for a 3/2 target
set. It submits three PREPAREs, selects the first two durable responses,
cancels the outstanding logical PREPARE, and drains all three Go callers
before submitting metadata-only COMMITs. The RDMA backend retains its own
registered payload reference through transport completion. Both selected
COMMITs must acknowledge durability. Unknown outcomes keep the original
intent reclaimable and retry only with a fresh, registered ChunkID. The SDK
race suite tests the two-ACK boundary, the payload drain and the retry with
new identity.

Use `omnistorectl pool create --mode immutable --pg-size 3 --write-acks 2`
with the usual name, PG count and failure domain to request policy version 2.
Omitting `--write-acks` keeps all-ACK semantics. This is a new-pool policy,
not an online conversion. The old SDK and OSD control plane reject v2 rather
than silently sending v1 PUTs. A restarted quorum PG waits for a matching
placement before serving data or repairing; an incompatible local disk
policy is rejected. Deploy compatible components before provisioning v2.

The three-OSD live scenario uses the public SDK to write with one OSD down,
then SIGKILLs the writer without closing the SDK. It checks a read after
stopping one of the two acknowledged replicas, restarts that replica and the
originally absent OSD, and reads the original bytes directly from all three
before testing delete. TCP and Soft-RoCE were tested with file-backed SPDK
io_uring in WSL. These runs do not establish physical NVMe behavior, corrupt
COMMITTED repair, or a safe live membership transition.

```mermaid
sequenceDiagram
    participant SDK as Native SDK
    participant Ready as Two selected replicas
    participant Lag as Remaining replica
    participant Shard as Surviving source Shard
    par Send PREPARE to all configured replicas
        SDK->>Ready: PREPARE payload
        Ready-->>SDK: Two durable PREPARE ACKs
    and Third replica may be slow or offline
        SDK->>Lag: PREPARE payload
    end
    Note over SDK: Drain foreground payload borrowers
    SDK->>Ready: COMMIT matching content and ACK member IDs
    Ready-->>SDK: Two durable COMMIT ACKs
    Note over SDK,Ready: Put may return before the third replica catches up
    Ready->>Shard: COMMITTED index rebuilt from disk after restart
    Shard->>Lag: Probe for the committed ChunkID
    alt Peer reports absence
        Shard->>Lag: REPAIR with verified payload and evidence
        Note over Lag: Validate placement and reject local tombstone
        Lag-->>Shard: ACK after durable installation
    end
```

## EC layout v1

An Immutable chunk of length L uses one systematic Reed–Solomon stripe.
For K data slots and M parity slots, fragment length is ceil(L/K) bytes;
the logical stripe width is K times that length. The data slots contain
consecutive slices of the original chunk, with zeroes only beyond L. An
empty chunk has zero-byte fragments. The original length excludes all
padding; the LocalStore may separately pad its physical writes. The supported
v1 layouts are 2+1, 4+2 and 8+2, with a 4 MiB logical chunk limit. A healthy
byte range maps directly to the intersecting data slots only.

The v1 parity rows use the systematic Cauchy matrix over GF(2^8) with the
0x11d reduction polynomial and parity coefficient inverse(row XOR column).
The SDK uses the MIT-licensed klauspost/reedsolomon v1.9.11 already pinned
in the JuiceFS dependency graph. It bounds the encoder to one goroutine,
borrows complete data spans while encoding, and allocates only parity and
padding storage. The OSD uses BSD-licensed ISA-L from the Linux build
environment, independently of optional SPDK acceleration. Fixed Go wire
vectors verify reconstruction of both data and parity for every tolerated
loss pattern in all three layouts. Before a reconstructed fragment can be
sent, the decoder also checks the SHA-256 of the logical chunk and rejects
nonzero tail padding.

The local EC PG persists the ordered placement in config format 4 and the
fragment state in record format 5. Each fragment identifies its slot,
layout version, logical length, and the 32-byte SHA-256 of the logical
chunk. PREPARE validates the identity, fragment length and CRC before
durable staging. COMMIT requires the same fragment metadata and evidence
listing every configured OSD exactly once. Only committed fragments are
visible to reads and stat; DELETE persists a tombstone before releasing
the payload. The EC repair receiver uses the same durable write path. It
rejects tombstones, conflicting identities and invalid evidence, and
rewrites a matching payload before acknowledging repair of an existing
fragment. The replication repair sender is not used for EC fragments.

EC repair reuses the Shard's bounded background poller and scans committed
records, rebuilding the scan index from disk on restart. The sender asks the
target to verify the fragment without returning its payload. A healthy
target needs no transfer, and a tombstone stops the attempt. For a missing
or CRC-damaged target, the sender gathers K committed fragments in the same
layout and with the same logical identity, validates the reconstruction and
persists the target slot through the repair receiver. The job holds at most
one peer request at a time, keeps at most a logical chunk of source bytes
plus one decoder scratch fragment, and sends from a bounded DMA pool.

Individual CRC vectors validate local bytes, not cross-fragment identity.
Reconstruction must use verified fragments with matching identity,
placement, and commit evidence.

The SDK EC coordinator issues concurrent PREPAREs, drains all completions
before COMMIT, and requires every durable COMMIT ACK. It resolves length
with a metadata-only stat and fetches only intersecting data spans on a
healthy read. If a span fails, it collects K matching full fragments,
reconstructs the data, and checks the logical SHA-256 before returning
the requested range. Observing a committed fragment without enough
matching shards is not a global NotFound. Native SDK operations dispatch
by the versioned policy in the PG map. The OSD requires the EC access
version for reads, stat, and deletes so that a replication client cannot
interpret a fragment as an entire chunk or delete it accidentally.
The SDK must register the complete ordered placement before fanout, and the
legacy three-slot replication intent is unchanged. EC intents retain the
layout version and up to ten ordered OSD IDs; a changed slot prevents SDK
reclaim. A durable attempt identity is required in addition to matching
placement. See [Immutable replication](immutable-replication.md) for the
conditional reclaim protocol and caller-side publication fence.

With SDK metrics registered, `omnistore_sdk_stage_duration_seconds` reports
`ec_encode` for each codec invocation on the write path and `ec_decode` only
when a read reaches reconstruction. These measurements exclude network I/O and
the logical SHA-256 pass. Fragment RPCs contribute to the SDK's local OSD health
tracker, including outstanding payload bytes. The tracker does not skip EC
slots or reduce the number of required ACKs.

Native clients with a registered metrics registry expose
`omnistore_sdk_osd_inflight_requests`, `omnistore_sdk_osd_inflight_bytes`,
`omnistore_sdk_osd_latency_ewma_seconds` and `omnistore_sdk_osd_health_state`.
These scrape the local health tracker, not the Monitor; the labels are OSD ID
and, for latency only, read/write direction. The byte gauge counts requested
payload in flight, not bytes observed on the wire. Idle samples expire and the
collector is unregistered on client close. No request-time metrics labels are
allocated to export these gauges.

Provision a new Immutable EC pool with:

```sh
omnistorectl pool create --name ec-pool --mode immutable --pg-count 8 --failure-domain osd --ec 2+1
```

`--ec` accepts `2+1`, `4+2` or `8+2`, derives `--pg-size=K+M`, and cannot be
combined with `--write-acks`. Each PG needs K+M distinct eligible failure
domains. Monitor stores policy version 3 in the existing per-pool policy field
with a nested EC layout version 1. Previous policy readers reject version 3;
upgrade the Monitor, OSDs and SDK before provisioning. An existing pool cannot
be converted in place. The PG map retains slot order, and an OSD only activates
a recovered EC PG when its persisted layout, placement epoch, shard and ordered
members match. At least K live slots are needed to read, and all K+M are needed
for a successful write. Planned member replacement uses the durable transition
described above and transfers slot-correct fragments before publishing the
new map. A health change alone cannot reorder slots or replace a member;
permanent source loss without its retirement evidence is not supported.

`TestLiveErasureDurability` passed on three OSDs with EC(2,1) over both TCP
and Soft-RoCE in WSL, using file-backed SPDK io_uring. The test reads back
each encoded fragment directly, compares full and range reads, kills the OSD
holding the first data slot, verifies degraded reads and rejects a successful
write without the missing slot, then restarts that OSD and checks persisted
fragment bytes and deletion. This is not a physical RDMA or NVMe measurement,
and restarting an intact disk does not prove repair of a lost fragment.
The same durability checks passed over TCP and Soft-RoCE with six OSDs for
EC(4,2) and ten OSDs for EC(8,2). The wider Soft-RoCE runs used the `4daf9a19`
SDK and file-backed SPDK io_uring; the three phases passed for each layout.
Those live runs removed one slot. A later Soft-RoCE/io_uring run, using the
`48ad34ce` production changes and the extended SDK durability test based on
`aafdf26a`, tested two missing data slots for both EC(4,2) and EC(8,2).
At K live slots, full and range reads matched byte-for-byte, and a new write
failed without publishing a reference. At K−1, both reads returned
`ErrUnavailable`, zero bytes and left the destination unchanged. Restarting
the original disks and marking the automatically evicted OSDs back `IN`
preserved the ordered placement. Direct reads verified every slot before
deletion. Both runs completed successfully in `ec-double-loss.TOzmbn`.
This does not cover every tolerated loss pattern, lost-disk reconstruction,
or replacement. An
additional EC(2,1) TCP run stopped the first data-slot OSD, found the unique
encoded fragment on its private lab disk and flipped one payload byte without
touching the metadata. After restart, the SDK verified the independently
encoded bytes by reading directly from the damaged OSD, not by falling back
to another slot. This run verifies autonomous CRC-damaged payload repair;
it does not cover corrupt fragment metadata or permanent member replacement.

The same injected CRC failure was rerun with a 250 ms repair interval on
`22943ec4`. The successful repair exposed one corrupt observation, one
durable repair of 196,615 bytes and one successful recovery-duration sample.

The current JuiceFS adapter (`95f97588`, built with the local SDK from
`d5fa7d76`) passed real FUSE and S3 Gateway checks on separate Immutable
3/3 and EC(2,1) pools over TCP and SPDK io_uring in WSL. Each run used
three OSDs and eight PGs. FUSE verifies write, fsync, rename, unmount,
remount and byte comparison; Gateway verifies upload, restart, list,
full and cross-chunk range reads and deletion. Each path used separate
Redis databases. These are functional checks, not benchmark measurements
or evidence for the current Soft-RoCE + SPDK NVMe configuration.

`TestLiveRDMAReadAfterOSDRestart` passed twice on the `af07675d` SDK base
with three Immutable 3/3 OSDs using WSL Soft-RoCE and file-backed SPDK
io_uring. The second run required the original IP and port to remain unchanged.
One SDK instance wrote and read 4 MiB; after SIGKILL of OSD 1 it observed a
connection failure on that endpoint and read identical bytes through a surviving
replica. After same-disk restart without formatting, the same instance read
all 4 MiB directly from OSD 1, compared every byte and deleted the test chunk.
This verifies same-endpoint reconnect and intact-disk recovery, not an RDMA
write or COMMIT response-loss case. The opt-in test and barrier procedure are
documented in [the robustness guide](../../tests/robustness/README.md).

On the same Soft-RoCE and file-backed io_uring backend, the separate
`TestLiveQuorumLostRDMACommitACK` passed with a 3/2 pool and a freshly built
native library. The native send guard now accepts registered buffers for
`OWNED_PREPARE` and `OWNED_PUT`, without changing buffer ownership or frame
layout. Two replicas returned successful COMMITs for each initial attempt.
Suppressing one response at the Go transport boundary yielded no reference
without retry, and a new ChunkID and write intent with retry. The test read
the original bytes from the OSD whose ACK was suppressed, verified idempotent
reclaim and rejected stale replay, then confirmed the new ID still read back.
That first injection verified SDK behavior against real durable replies, not
missing RDMA sends. A later three-OSD Soft-RoCE run independently suppressed
one successful `OWNED_COMMIT` response per attempt at the RDMA server before
serialization and SEND. The SDK observed a real timeout while the other
replica acknowledged. Without retry it returned `ErrUnknownOutcome` wrapping
the timeout; with retry it published a fresh ID. The dropped responder still
served the original bytes, and reclaim and replay checks passed. Write Once
preserves potential mutation on cancellation or timeout without marking a
request canceled before replica fan-out as uncertain. These results do not
model physical packet loss or dropped HCA completions.

`TestLiveMonitorRestartPreservesImmutablePlacementAndIDs` passed in the
three-OSD WSL Soft-RoCE/io_uring lab with a single embedded-etcd Monitor.
After SIGKILL of the Monitor, allocation failed but all three unchanged OSDs
served the original bytes through their known endpoints. After restarting on
the same etcd directory, the old SDK's next reservation was `[131073,196608]`,
above the pre-crash `[65537,131072]`. A fresh SDK resolved the same placement,
read the original chunk, and wrote and read back ID `196609`. This is not a
multi-Monitor failover test or a guarantee of cached public reads during a
prolonged Monitor outage.

### Same-build live fault replay

On SDK `e9164fd3`, the TCP and Soft-RoCE clusters used identical SDK,
Monitor and OSD binaries and file-backed SPDK `io_uring`. In the 3/2 test,
the third replica was offline when the writer got two durable COMMIT ACKs.
The writer overwrote its input buffer and was killed without closing the SDK.
After stopping one acknowledged replica, a new SDK read and compared the data
from the surviving replica. Both stopped OSDs then restarted on their intact
disks. Direct reads verified all three copies before Delete and NotFound.
On a separate Soft-RoCE 3/3 cluster, the same binary set also passed the 4 MiB
same-endpoint OSD restart and single-Monitor restart/ChunkID tests described
above. All three harnesses exited zero; logs and checksums are retained in
`da5a7d2d-acceptance/e9164fd3-live-faults/` in the WSL lab archive.

The same unmodified binaries also passed the 3/3 write-interruption and 3/2
client-boundary COMMIT-ACK loss tests. For 3/3, both surviving OSDs served the
original 4 MiB while the third was paused. Killing the paused OSD disconnected
the RDMA client, which returned an unknown outcome and no reference. After
same-disk restart the retry used a new identity, all replicas rejected replay
after reclaim, and direct reads verified the new bytes on all three copies.
For the 3/2 pre-SEND replay, only the RPC server object was rebuilt with the
test patch and relinked against the same libraries into a separate lab OSD
binary. Two successful COMMIT replies were suppressed before SEND, one per
subtest. The SDK never published the uncertain ID, retried with a fresh ID
when allowed, and directly verified previously committed bytes and reclaim
fencing. Both test logs and sets of hashes are in the same archive; neither
injection is evidence of physical link-level loss or HCA completion loss.

`TestLiveMutableCachedLeaderFailover` passed on `996587fa` using three OSDs
with TCP and file-backed SPDK io_uring in WSL. After killing the cached Leader,
the client read the previously acknowledged bytes, appended data through the
replacement Leader and compared the combined result. This does not replace
the full Mutable regression suite.

### Long-sample multi-PG read verification

`uniform-pg-tail.TXJbQI` used WSL Soft-RoCE with three OSDs and file-backed
SPDK io_uring, a 3/3 pool, and Backup Read disabled. The 64 MiB dataset
contained two 4 MiB chunks per PG, verified by Native Write Intent for all
eight PGs. At concurrency 8, each case measured 10,000 successful reads;
sequential assigned exactly 1,250 reads per PG, random sampled equally
weighted chunks with replacement, and the hot case used one chunk.

| Workload | MiB/s | IOPS | P50 ms | P95 ms | P99 ms | P99.9 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Sequential across PGs | 2193.2 | 548.3 | 14.64 | 17.95 | 19.84 | 23.50 |
| Random across PGs | 2150.2 | 537.6 | 14.83 | 18.47 | 20.26 | 23.41 |
| Single hot chunk | 2181.1 | 545.3 | 14.66 | 18.08 | 20.16 | 23.84 |

Each case measured 1.00× SPDK bdev read amplification. SDK and aggregate
OSD CPU time were respectively 12.02–12.66 s and 54.69–55.73 s per case;
the SDK sampled RSS peaked at about 285 MiB and 46.34–48.09 Go allocations
were recorded per operation. RXE exported packet counts, not wire bytes.
These single runs measure a small, repeatedly read dataset on colocated
software endpoints. They do not establish physical RDMA or NVMe bandwidth,
hardware zero-copy rate, write tail latency, or multi-shard scaling.

### Long-sample policy comparison

WSL TCP + SPDK `io_uring` on sparse tmpfs-backed devices, 8 PGs, 64 MiB
balanced seed, concurrency 8, Backup Read disabled, and 10,000 successful
operations per case. The cluster was fresh per policy, with one OSD per
required member. Writes include durable acknowledgements; throughput below
excludes batch cleanup but includes the active workload's write latency.

| Policy | Sequential read MiB/s | Write MiB/s | Write P99 ms | Write P99.9 ms | SPDK write amplification |
| --- | ---: | ---: | ---: | ---: | ---: |
| Replication(1,1) | 2193.5 | 1342.4 | 32.82 | 36.30 | 1.00195 |
| Replication(3,3) | 4534.5 | 848.6 | 50.89 | 58.20 | 3.00587 |
| Replication(3,2) | 4501.8 | 881.2 | 57.51 | 68.17 | 2.94770 |
| EC(4,2) | 1731.6 | 1254.2 | 44.27 | 54.05 | 1.51760 |
| EC(8,2) | 1384.0 | 1216.9 | 49.79 | 61.21 | 1.27932 |

The first 1/1 run hit a BlobStore allocation error on an 8 GiB device during
the write case. The passing runs used 32 GiB sparse devices so the test could
retain tombstones for 10,000 distinct writes. The different OSD counts,
software networking and file-backed storage limit the comparison; one run
per policy does not establish physical device utilization or regression.

The [matched Backup Read comparison](../../tests/README.md) is a separate
single-request experiment with a 200 ms pause in both arms.

### Backup Read under healthy concurrent load

On the same isolated WSL TCP + SPDK `io_uring` 3/3 cluster, four runs used
off/on/on/off order, a balanced 64 MiB seed across eight PGs, concurrency 8,
and 10,000 successful 4 MiB reads per workload per run (80,000 total, excluding
warmup). No OSD was paused. Both arms collected SDK metrics. Enabled runs
used a fixed 2 ms delay and an SDK budget of eight. Each cell is the range
over its two runs; the P99.9 column is not a pooled percentile.

| Workload / Backup Read | MiB/s | P99.9 ms | SPDK read amplification | Backup launches / wins per 10,000 reads |
| --- | ---: | ---: | ---: | ---: |
| Multi-PG sequential / off | 4913.0–4951.8 | 15.09–15.20 | 1.00000 | 0 / 0 |
| Multi-PG sequential / on | 3353.8–3406.6 | 22.39–23.28 | 1.30680–1.30800 | 3216–3228 / 850–921 |
| Single hot chunk / off | 4954.3–5004.0 | 14.81–14.93 | 1.00000 | 0 / 0 |
| Single hot chunk / on | 3404.0–3412.6 | 21.13–21.41 | 1.30310–1.30480 | 3146–3181 / 862–868 |

This aggressive threshold hurt both throughput and tail latency on healthy
nodes. The comparison does not establish an optimal threshold or adaptive
policy behavior. SPDK bdev deltas are sampled per batch; late speculative
work can cross a sample boundary. The ratios are not physical NVMe or
network amplification. The run logs and binary hashes are retained in the
WSL lab archive `da5a7d2d-acceptance/backup-concurrent/`.

### RDMA/NVMe measurement on an existing test cluster

Create a dedicated Immutable test pool on an isolated RDMA/SPDK NVMe
deployment. The benchmark allocates, writes and deletes real test chunks; do
not point it at a business pool. Build `libomnistore_rdma_native.so` from the
same revision as the SDK and make it available to the linker and loader:

```sh
export CGO_LDFLAGS="-L$OMNISTORE_NATIVE_LIB_DIR"
export LD_LIBRARY_PATH="$OMNISTORE_NATIVE_LIB_DIR${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export OMNISTORE_E2E_MONITORS="$TEST_MONITORS"
export OMNISTORE_IMMUTABLE_PERF_POOL_ID="$TEST_POOL_ID"
export OMNISTORE_IMMUTABLE_PERF_RDMA_PORT="$TEST_CLIENT_RDMA_PORT_SYSFS"
export OMNISTORE_IMMUTABLE_PERF_UNIFORM_PGS=8
bash tests/performance/immutable/run-attached.sh --dedicated-test-pool
```

The runner requests explicit RDMA and reports latency, SDK CPU, RSS,
allocations and client port counters. With `OMNISTORE_IMMUTABLE_PERF_PAGE_LEASE=1`,
it also counts native and fallback leases; configure sufficient
`OMNISTORE_IMMUTABLE_PERF_NATIVE_PAYLOAD_SLOTS` for the selected concurrency.
When OSD sockets and PIDs are accessible on the same host, pass the existing
`OMNISTORE_IMMUTABLE_PERF_SPDK_SOCKETS` and
`OMNISTORE_IMMUTABLE_PERF_OSD_PIDS` lists. For distributed hosts, sample the
corresponding per-OSD CPU and SPDK bdev counters on each server. Keep the
RDMA port exclusive to the test and record link rates and device limits
before interpreting byte counter deltas as utilization. Packet-only RXE
counters do not measure byte bandwidth. Physical runs remain unverified.

### EC read and write sequence

```mermaid
sequenceDiagram
    participant Upper as JuiceFS or native caller
    participant SDK as Native SDK
    participant Monitor
    participant OSD as Ordered OSD slots
    Upper->>SDK: Put chunk with write intent
    SDK->>Monitor: Get placement on cache miss
    Monitor-->>SDK: EC policy and ordered placement
    SDK->>Upper: Register ChunkID and ordered placement
    SDK->>OSD: PREPARE each fragment in parallel
    OSD-->>SDK: All durable PREPARE ACKs
    SDK->>OSD: COMMIT matching fragment identity and all slot IDs
    OSD-->>SDK: All durable COMMIT ACKs
    SDK-->>Upper: Return reference for publication
    Upper->>SDK: Read byte range
    SDK->>OSD: STAT and read intersecting data spans
    alt Missing or corrupt data span
        SDK->>OSD: Fetch K verified full fragments
        SDK->>SDK: Reconstruct and check full logical digest
    end
    SDK-->>Upper: Return requested bytes
```

## Repair Metrics

`omnistore_chunkserver_immutable_repairs_in_flight{policy}` measures active
repair attempts from a missing or corrupt response until completion, by `quorum`
or `erasure`. A healthy or unreachable-peer probe does not increment it. The
scheduler advances a cursor with one operation in flight per shard; there is no
materialized pending queue. A zero gauge does not imply full replication.

Use the rate of `omnistore_chunkserver_immutable_repair_payload_bytes_total`
for durably acknowledged repair throughput, `omnistore_chunkserver_immutable_repair_events_total`
for attempt and observation rates, and the `immutable_repair` stage histogram
for elapsed time after detection. Missing and corrupt events may repeat across
sources and scans; they are not counts of unique under-replicated chunks or
missing fragments. Monitor tracks placement, not per-chunk durability; an OSD
cannot infer JuiceFS publication or orphan state from a local PREPARED or
COMMITTED record. Exact cluster-wide gauges require reconciliation of replica
inventory or the upper-layer publication journal, not summing repair events.
