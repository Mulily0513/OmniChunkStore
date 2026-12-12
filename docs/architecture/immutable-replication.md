# Immutable client replication

## Ownership and states

Monitor owns the authoritative fixed placement and the decision per pool, PG
and object ID. The decision records the epoch, logical length and SHA-256
digest. Its etcd transitions are absent → reserved → committed, with a
deleting → deleted transition. A reservation pins the identity; identical retries
reuse it and different content conflicts. Payload never passes through etcd
or Monitor. The SDK path currently uses epoch 1, not dynamic membership.

Each OSD owns its local payload and record. A record is absent, prepared,
published or deleted. Prepare flushes payload before persisting and flushing
the record. Publish persists the visibility transition; a prepared record is
not returned as an ordinary object. The object lock serializes local replica
operations with readers. Tombstones remain after their payload is reclaimed.

## Write and visibility

### Decision Raft authority for new PGs

The SDK discovers the authority through `get_leader`. For a Decision Raft
PG, it reserves the identity at the leader, sends Prepare with payload
directly to every member, and asks the leader to commit. The leader verifies
durable replicas independently of client acknowledgements before proposing
Commit. Raft replicates metadata, not the payload. The PG persists its
Monitor-provided MinCopy at creation; zero means the entire placement.
A successful Commit requires both the configured number of matching durable
payloads and a Raft quorum for the decision. Success also waits for publication
on the serving leader. Unfinished members remain durable publication duties.
A missing payload can be copied directly from a remote OSD that has applied
the same committed decision; this path does not query the legacy Monitor CAS
table. If a source has not caught up yet, publication can retry.
After Commit, a Publish retry uses the same identity, including after a
leader change. Raft failures never trigger fallback to Monitor CAS.

Read, Stat, and Delete use the leader. A committed delete intent hides
the object and fences republication. Persisted per-member work is retried
after failover. List merges leader pages for all-Raft pools; mixed
authority pools return unavailable rather than an incomplete list.

Three-replica TCP/AIO validation with MinCopy=2 rejected a single durable
payload while the Raft quorum remained online. With two durable payloads and
the leader's Prepare withheld, it recovered the payload remotely and read
back exact bytes from the same leader (`decision-mincopy-gate.4G5iT0`).
Strict Soft-RoCE/AIO accepted a write with one OSD stopped, then acknowledged
publication on that member after it restarted and read back exact bytes
(`decision-mincopy-rxe.Ue9XPO`). After repair, restarting Monitor and all
three OSDs on the same disks recovered the object; Delete and a subsequent
same-identity Put rejection also passed (`restart-result.log`).
In a separate TCP/AIO run (`decision-pending-restart.5kq2r4`), the SDK
completed a write with the third OSD offline. Both surviving OSDs were
then killed before the third member's publication acknowledgment. After
all three restarted on the same disks, the leader completed pending
publication and the SDK read back exact bytes without another write.
The same pending-publication crash window passed with strict Soft-RoCE/AIO
(`decision-pending-rxe.D1dDRL`) and mixed Auto (`decision-mincopy-auto.tsPuxW`,
two dual-transport OSDs and one TCP-only OSD). Monitor stayed online in all
three pending-publication runs. On a fresh mixed cluster, a single native Auto
SDK instance passed Mutable write/stat/read/delete and Immutable Decision Raft
put/conflict/read/stat/list/delete, including rejection of a Put after Delete
(`decision-dual-pool.aLmw91`).

JuiceFS linked the workspace SDK and used a real three-replica Decision Raft
pool. TCP Object and FileSystem integration passed (`decision-juicefs-tcp.5lLrAk`).
Strict Soft-RoCE Object integration passed encrypted I/O, empty/small/max-size
objects, 16-way reads with retries disabled, and cancellation
(`decision-juicefs-rdma-ready.lMunwJ`). The first RDMA run waited only for the
leader of PG 1.2 and failed on initial PG readiness and concurrent reads
(`decision-juicefs-rdma.doJjVJ`); neither failure reproduced when the same
binary ran after all three PGs elected leaders. That does not independently
explain the first concurrent-read failure. These binaries predate the final
SDK `UnknownOutcome` classification guard.

TCP/AIO with the heartbeat catch-up fix passed Delete while the third replica
was offline after a MinCopy=2 write. The returning member acknowledged cleanup
without acknowledging publication; the object remained unreadable and the same
ID could not be recreated (`decision-delete-catchup.Je0YAB`). The standalone
Raft Core test fails on the previous implementation when a peer acknowledges
only its old durable prefix and no new proposal arrives. The fixed core
dispatches replication without committing on the heartbeat itself. This fixes
a demonstrated catch-up gap, not necessarily every cause of the earlier
intermittent cleanup timeout. Mutable cached-leader failover on the same OSD
build passed readback and subsequent writes (`mutable-catchup-regression.vVUxh4`).

A separate three-replica TCP/AIO run deleted an object with one replica offline,
waited for that replica's cleanup acknowledgement after rejoin, then replayed
the original payload using `DECISION_PREPARE` on all three replicas. Each returned
`ESTALE`; public Read returned not found and Put rejected reuse of the ID
(`decision-replay-deleted.L685ML/result.log`). This verifies a late repair arrival
after cleanup, not deletion overlapping an already in-flight repair write.

A separate TCP/AIO fault-injection run paused the returning replica after repair
payload and PREPARED metadata were durable, but before the Prepare completion
released the replica lock. Delete committed and applied on that replica while
the completion was held. On release the member was never acknowledged as
published, cleanup was acknowledged, and replay plus public Read/Put checks
passed (`decision-repair-overlap.iWdi9R/result.log`). This covers the held
completion window, not a stall inside the device write itself.
The same schedule passed on three strict Soft-RoCE/AIO replicas with the
current native RDMA SDK test binary. The returning replica released the barrier
after applying Delete and acknowledged cleanup, not publication; all three
replicas rejected replay (`decision-repair-overlap-rxe.kl0WJ0/result.log`).
This is software RDMA coverage, not physical hardware validation.

The leader alternates pending duties with probes of already acknowledged members.
A definite missing record triggers the existing committed-identity repair and
publication path; an unreachable member or an identity mismatch does not.
The cursor is an in-memory scheduling hint, not durable state.
In a three-replica TCP/AIO run, one member first acknowledged publication and
passed direct byte-for-byte readback. Its disk was then rolled back to before
the write and all three OSDs restarted, preserving both surviving disks.
Without a client rewrite, the rolled-back member acknowledged publication again
and passed direct readback; public SDK Read also passed
(`decision-acknowledged-loss.FVUF3r/result.log`). This does not cover digest
scrubbing or repair of an existing corrupt record.
The same rollback and restart schedule passed on three strict Soft-RoCE/AIO
replicas with the native Go RDMA backend. The rolled-back member acknowledged
publication again; direct member readback and public SDK Read both passed
without a client rewrite (`decision-acknowledged-loss-rxe.xrlmwn/result.log`).

### Decision Raft backup read

Separate payload retrieval from the visibility decision. A backup payload RPC
may fetch only a locally published, checksum-verified object on a member of the
requested placement epoch. It is an internal candidate retrieval operation,
not an alternative implementation of the public Read or Stat RPC. A locally
applied Commit cannot authorize a public read: the follower may have missed a
Delete that already returned to the caller.

After receiving a candidate, the SDK must ask the current Decision Raft leader
to validate the candidate's full digest and logical size against the committed
identity for that epoch. This check is metadata-only and must use the existing
leader read gate; it must not require the leader's local payload to be healthy.
A successful final check is the read's linearization point. A deleted or
uncommitted decision, stale placement, or unavailable authority must not return
candidate data. The SDK can retry leader discovery but must not fall back to
legacy Monitor authority. The initial implementation can transfer and verify
the complete object before slicing the requested range, including empty objects.

Acceptance needs both an unavailable leader payload with live Raft authority
and a Delete committed between candidate retrieval and final validation.
The three-replica TCP/AIO integration test injected an ordinary-read checksum
failure in the SDK transport wrapper, then verified a real follower range read
with leader validation. A second read committed a real Delete after candidate
retrieval but before validation and returned no bytes with `ErrNotFound`
(`decision-backup-delete.2L6Xvi/result.log`). This does not simulate physical
disk corruption.
The same range-read and intervening Delete assertions passed on three strict
Soft-RoCE/AIO replicas with the native Go RDMA backend and no TCP fallback
(`decision-backup-delete-rxe.ImFwgh/result.log`).

### Legacy Monitor authority

1. The SDK resolves the authoritative replica set and reserves the identity.
2. It sends `CLIENT_PREPARE` directly to all members in parallel.
3. Monitor uses `VERIFY` against each member in the authoritative placement.
   Only matching durable records count. MaxCopy is the fixed replica count;
   MinCopy defaults to MaxCopy, or comes from the Monitor pool's
   `immutable_min_copy` setting. Replica ACKs alone are not a commit decision.
4. For a pool configured below MaxCopy, the commit CAS records pending work
   for every member, including those prepared but not yet published. It also
   records the handoff guarantee exposed by the Monitor decision response.
5. The SDK attempts to publish on every member. It may return success with
   fewer publish acknowledgements only if at least one member published and
   Monitor confirms the same committed identity with durable handoff.

In `sdk/go/internal/immutable/prepare.go`, `replicateCount` creates one
payload-bearing `CLIENT_PREPARE` per distinct OSD and calls `callReplica`
with that OSD's endpoints. The Primary field identifies the placement; it
does not select the transport destination. `TestLiveReservePrepareVerify`
verifies the resulting prepared records independently at each OSD, checks
that the default full-copy commit rejects a missing replica, and checks that
an uncommitted record cannot be published or read. The three-replica TCP
replay against `07398406` is recorded in the Heavyweight Client test matrix.

Configure MinCopy at Immutable pool creation. For example:

```bash
omnistorectl pool create --name archive --mode immutable --failure-domain osd \
  --pg-count 2 --pg-size 3 --immutable-min-copy 2
```

Omit `--immutable-min-copy` or set it to `0` to require all replicas. The
Monitor validates the setting and persists it with the pool; the SDK cannot
lower it. An explicit setting of two out of three tolerates one unavailable
member at commit; it does not guarantee survival of two further losses before
repair. Existing pools are not changed by this command.

Replica acknowledgement sets need not intersect to protect object identity:
they are not independent commit quorums. Every writer must first acquire
the same linearizable reservation key, and the commit CAS is conditional on
its revision and identity. MinCopy governs how many durable payload copies
exist at admission, not which value wins. Setting it to one permits one
durable copy at admission and therefore does not tolerate loss of that copy
before repair; use the default unless that availability tradeoff is intended.

This design keeps payload bytes off Monitor, but does not keep Monitor off
the normal Immutable create path. A new create needs Reserve and Commit,
and each OSD checks the committed identity before accepting Client Publish.
The tradeoff is a single authoritative identity even for non-intersecting
durability sets. This differs from the original requirement to keep Monitor
off the default write path; this limitation applies to legacy PGs.

Moving the decision off Monitor requires a separate authority for the
object identity, not merely a different payload acknowledgement threshold.
For example, with three replicas and MinCopy=1, two isolated writers can
each obtain a durable acknowledgement for a different payload. Local
create-if-absent cannot resolve that case. A metadata-only PG decision
quorum using the existing Raft implementation now serves new PGs.
It owns the reservation, commit and
tombstone together, fence stale epochs, and recover decisions after a
leader change, while leaving direct client payload fanout unchanged.

The cutover must preserve two existing transaction boundaries. Commit
makes both the identity and the List entry visible in the same transaction;
the final delete acknowledgement removes the List entry in the same
transaction that records the terminal tombstone. A PG decision state
machine can derive its local listing from those same applied decisions
instead of updating a second authority over RPC. A pool-wide List would
then merge the ordered PG results and fail explicitly on an unavailable
PG, rather than silently omit keys. Existing pools need a fenced migration:
quiesce legacy writers and repair, transfer reservations, committed records,
pending work and tombstones, then enable only the new decision authority.
Dual writing does not provide an atomic cutover.

Decision Raft uses `pg_group`, a dedicated decision state machine, a disk
log, and shard-local KV. It runs on the existing shard executor without
adding a thread. Existing PGs are not automatically migrated; a fenced
migration that preserves tombstones and pending work remains open.

The current Monitor migration fence is pool-scoped; exports are PG-scoped.
A point-in-time etcd range read is not a write fence: legacy CAS operations
compare per-object revisions, so they can still succeed after that range read.
The fenced transaction boundary must cover reservations, commits, delete and
repair acknowledgements, including their List index updates. OSDs also need
to refuse new legacy mutations and drain admitted operations before export.
Old binaries that do not honor these fences cannot participate in cutover.
The existing in-memory PG freeze is not proof of either drain or restart-safe
isolation. Also, the legacy List backfill can insert index entries without
decision rows, so a decision export alone is not a complete object inventory.
A cutover must reconcile these published objects against replica inventory
and verify their identities, or fail closed before activation.

Import must map states by meaning, not numeric value: Monitor encodes Deleted
before Deleting, while Decision Raft encodes Deleting before Deleted. Keep
reserved identities reserved. Preserve committed identities and conservatively
verify publication on every member; a legacy repair acknowledgement does not
replace a Decision Raft publication check. Preserve deleting objects as
non-visible with cleanup pending, and preserve completed tombstones even when
they have no payload. Neither absent data nor a missing List index means that
an object ID is reusable. Reject unknown states and wrong placement rather than
silently dropping records. A durable import and validation barrier on the
new Raft group must precede activation; interruption before that barrier leaves
the PG fenced, not writable through either authority.

Do not migrate an existing production pool with the current release. Leave
its PGs on the legacy authority and use a newly created pool for Decision
Raft. The pool fence must remain in place throughout a future in-place
cutover: activating one PG is not permission to reopen legacy mutations or
publish new pool routing. After the first activation, recovery must resume
the same cutover, not remove the fence and retry with a different manifest.
A rollback to binaries that ignore the fence is not safe.

The Monitor authorization lookup checks the original fence revision and the
exact PG, epoch and manifest digest in one etcd transaction. The OSD can
retry a completed local activation using its durable seal after restart.
These checks are not yet joined by an authenticated production control
path. The single-disk `localstore_demo_test` fixture exercised fence, stage,
activate and verify without reformatting between boots (exit codes
137, 137, 137, 0), including matching and stale activation retries.
It does not prove a coordinated multi-replica cutover.

The single-node SPDK/AIO recovery fixture verified the import persistence
boundary: it killed the process after applying an imported tombstone, reopened
the same disk without formatting, recovered the tombstone and exactly two
pending publish duties, then rejected a conflicting reservation and applied a
new one. This does not verify production cutover or multi-replica import.

The adapter needs separate application and proposal outcomes. In
`raft_apply.cc`, `finish_apply` treats a nonzero result as an unapplied
entry; returning `EEXIST` for a losing reservation through that callback
would stall replay. A rejected business command is an applied no-op with
a deterministic proposal error. Only inability to apply or persist it
should report failure to Raft; do not advance the checkpoint in that case.

Read and Stat try the first member from the placement map without a Raft
leader lookup. If the read falls back to another replica, it validates the
committed identity with Monitor and verifies the payload before returning it.
Stat fallback returns the committed size from the decision. Indexed List
uses the Monitor decision view: an atomic
commit adds the name, and the final durable delete acknowledgement atomically
removes it. Merely prepared objects are omitted. Existing pools use the
primary-published view until
`omnistorectl pool backfill-list-index` succeeds for that pool.

Delete intent fences creation, publication, and repair immediately, but it
does not mean all replicas have installed their tombstones. A successful local
Read or Stat can still observe an already-published record until its replica
installs the tombstone. If the preferred replica has already installed it,
the fallback decision query returns `Unavailable` while the delete is pending;
the SDK neither republishes data nor returns a definitive `NotFound` based
on that response. Indexed List retains a previously committed entry during
this interval. Thus List can return the name while a point query is temporarily
unavailable. The intent itself is not evidence that the object ever committed:
Delete can also fence an uncommitted reservation. After the final tombstone
acknowledgement, Read and Stat return `NotFound` and indexed List omits the
entry. This contract does not promise that independently issued calls during
an in-flight Delete observe an identical availability state.

A reader can resume publication of a committed identity if its prepared
payloads still exist; that procedure does not copy or reconstruct missing
payload. Existing published legacy objects can be retried with identical
content; unfinished legacy records are not adopted by the SDK protocol.

### Legacy writers

The server returns `ENOTSUP` for legacy Immutable Put and Delete and for
legacy replica `PREPARE` and `PUBLISH`. The wire messages and disk records
retain their existing definitions. Readers can still access existing
published records; unfinished legacy records are not adopted. Quiesce legacy
writers before upgrading the OSDs, and use the Heavyweight SDK for subsequent
mutations. Mixed-version rolling writes are not supported.

## Delete and recovery

### Decision Raft PG bootstrap

New Immutable PGs persist `requires_decision_raft` before allocating the
decision log and persisting initial Raft membership. The flag selects the
authority. A separate `decision_bootstrap_pending` bit proves that the
PG has not been activated. Creation clears it durably after initial
membership commits, before activating Raft or acknowledging creation.

A pending PG with durable log and membership uses normal Raft recovery,
checks membership and persists the activation fence before registration.
If either is missing, it stays frozen until a matching creation request
supplies peer endpoints. The retry allocates a missing log or reuses the
existing log only if its recovered tail is empty. PGs without a pending
marker are never reset or reopened under legacy authority on missing state.
Three-replica same-disk restarts passed `TestLiveImmutableDecisionRaftSDK`
after `SIGKILL` at each of the following points. Evidence is under `../.cache/`.

| Injection point | TCP/AIO | Strict Soft-RoCE/AIO |
| --- | --- | --- |
| Config persisted | `bootstrap-config.3U6mEh/result.log` | `bootstrap-rxe-config.XbuJYO/result.log` |
| Log allocated | `bootstrap-log.x8bSDx/result.log` | `bootstrap-rxe-log.Hz4CVA/result.log` |
| Membership persisted | `bootstrap-membership.IbI30j/result.log` | `bootstrap-rxe-membership.6FMlIM/result.log` |

The negative control hid an activated PG's log from recovery without altering
its disk. OSD refused startup with `-EUCLEAN`; removing the injection allowed
the same disks to boot and pass the SDK test (`bootstrap-membership.IbI30j`).

### Legacy Monitor authority

Monitor persists an epoch-bound delete intent and the pending member set
before sending any removals. This fences new commit and repair decisions.
Each member persists a local tombstone even if the object is absent. Monitor
records each acknowledgement with CAS and marks the decision deleted only
after every member acknowledges. Its leader worker resumes pending removals
without a client retry. The final transaction removes the name from indexed
List. Before that transaction a published replica can still serve Read or
Stat until its local tombstone; a decision-dependent fallback returns
unavailable rather than declaring the object absent or repairing it. The
legacy List still follows local visibility. An intent written by an older
Monitor that already removed the index is not re-indexed during recovery.
Successful deletion waits for all local fences, and local tombstones reject
late prepares and publications.

The revised delete boundary was exercised with three replicas in WSL. In
each run the public API test confirmed that the index remained visible during
a replica outage. After restarting Monitor and rejoining the killed OSD with
its original disk, `TestLiveHeavyweightResumeDelete` checked autonomous
completion, index removal, absence on Read/Stat, and rejection of a late Put.

| Transport | Lab under `../.cache/` |
| --- | --- |
| TCP | `heavyweight-linearize-restart.JgL1W7/result.log` |
| Forced Soft-RoCE | `heavyweight-linearize-native.m3VuFZ/rdma/result.log` |
| Mixed TCP/Soft-RoCE Auto | `heavyweight-linearize-native.m3VuFZ/auto/result.log` |

Before commit, an interrupted create leaves a reservation and possibly
prepared replicas. They are not readable; the same payload can resume the
write. There is no safe automatic reservation expiry or identity reuse yet.
After commit, publication can be retried with the same identity without
rewriting payload. A lost response is not proof of failure; the transport
does not blindly replay a request whose outcome is unknown.

For an already committed identity, a same-content `PutChunk` retry can
restore a missing replica without creating a new commit decision. If the
primary returns NotFound and a secondary can serve the range, the SDK
checks the committed decision, reads the secondary's complete payload,
and verifies its SHA-256, size and requested range. It then repairs only
the primary using the existing durable Prepare/Publish operations, which
retain the local tombstone fence. The repair attempt has a one-second
deadline. If it fails, the verified data can still be returned after Monitor
confirms that the same identity remains committed.

`TestLiveImmutablePrimaryReadRepair` passed on three AIO OSDs in TCP,
Soft-RoCE, and mixed TCP/Soft-RoCE configurations with the actual primary
restored to a pre-write disk image and a second OSD offline.
The range read repaired the primary, and all three replicas verified the
committed identity after the offline OSD restarted.

The client Chaser owns a payload copy, rechecks the committed identity and
refreshes routing before each retry. Its one active task has a three-second
deadline and at most two rounds. Close cancels and joins it before closing
DataRPC. A busy client or an interrupted task leaves recovery to Monitor.

The leader scans persisted handoffs and first attempts Publish on the target.
If it has no prepared data, a source OSD checks the committed digest and
sends bytes directly to the target. Monitor clears a pending member with CAS
only after successful Publish under the same identity. The Monitor never
transfers the payload. With a caller deadline, source copy attempts share
half of the remaining budget in bounded per-source slices. This leaves time
for a healthy source and for publication and acknowledgement. A timed-out
copy may have staged the same identity at the destination; later attempts
must still pass the original identity and deletion fences.
A separate cursor in the leader worker probes one
decision per tick, with a one-second deadline. For a committed identity
without pending repair, only an explicit replica `ENOENT` adds repair work
using the decision revision as a CAS fence. Transport failures and digest
conflicts do not schedule replacement. This is bounded discovery, not a
guaranteed detection deadline or a full corruption scrub. Automatic
reservation cleanup and online membership changes remain unimplemented.

See [Heavyweight Client](heavyweight-client.md) for live validation and its
limits.
