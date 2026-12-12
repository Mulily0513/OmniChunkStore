# Heavyweight Client V1

The Go SDK exposes one `Client`. Pool mode comes from the Monitor cluster map,
not from caller configuration. Both storage modes share metadata caching,
placement and the same DataRPC instance.

```text
Application / JuiceFS
          |
      Go Client
          |
          +-- Mutable: leader routing -> DataRPC -> Multi-Raft leader
          |
          +-- Immutable: reserve -> parallel prepare -> commit -> parallel publish
                         |              |                |              |
                       Monitor        DataRPC          Monitor        DataRPC
                         |              |                |              |
                        etcd         all replicas     VERIFY         all replicas
```

The public entry points are in `sdk/go/client.go`. Mutable operations reuse the
leader-aware executor; Mutable request construction, retry policy and list page
merging live in `sdk/go/internal/mutable`. Immutable write, verified read and
delete orchestration live in `sdk/go/internal/immutable`. Placement, the shared
metadata cache, and Monitor requests live in
`sdk/go/internal/routing`. `sdk/go/replicaverify` exposes the existing DataRPC
verification call to the Monitor module. The Monitor never handles payloads.

## Current Worktree Regression

### Repair with the first source paused

With a bounded repair context, copy attempts divide half of the remaining
deadline equally among candidate sources. The other half remains available
for destination publication and the decision-store acknowledgement. A source
timeout is not proof that its copy did not run; publication and retry still
use the same committed identity and existing fencing checks.

In isolated three-replica experiments, the destination was restarted from
a pre-write disk and the first source in the actual placement was stopped.
The destination passed direct verification and readback while that source
was still stopped; all replicas passed verification after it resumed.
TCP evidence is in `heavyweight-first-source.FXXKMV/result.log`; the old
Monitor failed the same role-based test with `ENOENT` in
`heavyweight-source-control.hBYnc4/result.log`. Forced Soft-RoCE and mixed
Auto passed in `heavyweight-native-device.4nkaYY/{rdma,auto}/result.log`.
These are WSL lab results, not physical RDMA results.
The 4 MiB variant also passed direct readback before resuming the first
source, on TCP (`heavyweight-max-repair.NyNeXL/result.log`) and on forced
Soft-RoCE and mixed Auto (`heavyweight-native-max-repair.90VXvv/{rdma,auto}/result.log`).

### Transport reconnect checkpoint: `aafd27e0`

Rebuilt the Monitor and `sdk/go` test binary with `-tags omnistore_rdma`
from this revision. In fresh three-replica WSL/AIO labs, both forced
Soft-RoCE and mixed TCP/Soft-RoCE Auto passed `TestLiveHeavyweightPublicAPI`
and `TestLiveHeavyweightResumeDelete`. The runner required both named
PASS lines, not merely a successful test-binary exit. The latter case
resumes deletion after a Monitor restart and restart of the killed OSD on
its original disk. Logs: `heavyweight-native-rerun.tEzJGi/{rdma,auto}/result.log`.
RDMA disconnects and rejected connections occurred during the injected
outage; the API assertions still passed. These runs do not establish
physical RDMA behavior or exercise the isolated TCP idle-pool EOF trigger;
the latter is covered by `TestResponseHeaderEOFDiscardsOtherIdleConnections`.

Fresh isolated three-replica TCP/AIO labs with the same Monitor revision
and freshly built Go test binaries also passed:

| Check | Evidence |
| --- | --- |
| `TestLiveImmutableWriterCrashMatrix`: SIGKILL after 0/1/2/all Prepare acknowledgments or after Commit before Publish, followed by a fresh process checking visibility and replica records | `heavyweight-crash-aafd27e0.jCqNPr/result.log` |
| `TestDockerImmutablePool`, `TestDockerImmutableUnavailable`, and `TestDockerImmutableRestart`: normal operations, follower outage, then all OSD processes killed and restarted on their original disks | `heavyweight-restart-aafd27e0.MIavK5/result.log` |

These labs reused the existing native OSD binary; they do not represent
a fresh C++ build or a machine power-loss test.

The following replays used the freshly built `aafd27e0` OSD and native
RDMA library as well as the rebuilt Go binaries:

| Check | Evidence |
| --- | --- |
| Release C++ build, 15 directly executed test binaries, and separate `test_immutable` run (CTest registers no tests) | `heavyweight-cpp-aafd27e0.OWL9xi/{build,unit}.log`, `heavyweight-fresh-osd.4ERadg/result.log` |
| TCP: normal Immutable API, follower outage, and original-disk recovery after all OSD processes were killed | `heavyweight-fresh-osd.kElrok/result.log` |
| Forced Soft-RoCE and mixed Auto: both pool APIs and interrupted-delete recovery | `heavyweight-fresh-native.klNWTx/{rdma,auto}/result.log` |
| Three-replica TCP: public API, conflicting creates, and stale-epoch delete rejected by the Monitor and all OSDs without changing readable bytes | `heavyweight-epoch-aafd27e0.PUN4VJ/result.log` |
| Legacy same-disk upgrade: offline backfill refused without setting the ready key; online retry, read/List, same-content adoption, conflicting Put and Delete verified | `heavyweight-legacy-aafd27e0.UqwRJo/result.log` and `legacy-binary-sha256` |
| Mixed Auto, explicit MinCopy=2 of 3: writer SIGKILL after acknowledgment, fresh read while one OSD is offline, durable handoff across Monitor restart, and verified original-disk repair | `heavyweight-mincopy-aafd27e0.mCoHQF/result.log` and `{committed,restarted,repaired}.json` |
| Three-replica TCP: real repair held until Delete completes, late target reply `ESTALE`, and Read/Stat/List remain absent | `heavyweight-delete-repair-aafd27e0.SBECDN/result.log` |
| Three-replica TCP: lost Commit reply and lost replies from all Prepare targets | `heavyweight-lost-outcome-aafd27e0.XMp9Oq/result.log` |

**Post-publication replica discovery follow-up (uncommitted Monitor change):**
after a full-copy successful write, the TCP lab rolls the primary back to its
pre-write disk image. The baseline Monitor leaves the replica missing; with
the discovery cursor, direct replica VERIFY and Read confirm that all copies
are restored without an SDK read-repair or write retry. Evidence:
`heavyweight-autonomous-repair.YXL3yA/{baseline,audit}/result.log`. This is a
missing-copy test, not corruption remediation or a scan-latency guarantee.
The same missing-copy check passed on forced Soft-RoCE and mixed Auto
(`heavyweight-discovery-native.Oglz7K/{rdma,auto}/result.log`), using the
Monitor patch saved in `heavyweight-audit-native.fpPRmB/monitor.diff`.
That Monitor also passed the public API and resume-delete tests on both
native topologies. The TCP late-repair interleave still returned `ESTALE`
(`heavyweight-delete-repair-audit.XF2wyS/result.log`); the embedded-etcd
decision-store test independently rejects a stale audit CAS after delete intent.
The follow-up that splits the probe budget among replica RPCs and reserves
time for the decision CAS replayed the same disk rollback successfully on
TCP (`heavyweight-discovery-deadline.NtGPXg/result.log`) and on forced
Soft-RoCE and mixed Auto (`heavyweight-native-deadline.bC9pP5/{rdma,auto}/result.log`).
These replays did not separately inject a stalled verification endpoint.
The native paused-peer `Close` race test passed in `heavyweight-close-current.2gu8ov/result.log`.

JuiceFS Object and filesystem tests were rebuilt against this SDK. Both
three-replica labs passed object I/O, canceled requests, encrypted object
I/O, and the foreground `memkv` filesystem test with the `DeleteSlice`
test callback. TCP: `heavyweight-juicefs-aafd27e0.kZcP9F/tcp/result.log`.
Forced Soft-RoCE (`OMNISTORE_SDK_DATA_TRANSPORT=rdma`):
`heavyweight-juicefs-rdma-aafd27e0.U0XjRd/result.log`. The earlier RDMA
run omitted that setting and failed endpoint selection. The successful
runs do not cover FUSE or physical space reclamation.

The build under test includes both the Immutable remap guard and pool ID
reservation under the pool-map lock. The public API cases enable cross-PG
pagination, and the interrupted-delete cases require the fixture object and
an OSD restart rather than accepting a skipped test.

| Gate | WSL lab under the sibling `.cache` directory |
| --- | --- |
| Three-replica TCP: Prepare verification, public API, and automatic interrupted-delete recovery | `heavyweight-current-pool-id-api.ogNT2Q/result.log` |
| Three-replica forced Soft-RoCE and mixed Auto: public API and automatic interrupted-delete recovery, rebuilt Monitor and SDK | `heavyweight-current-pool-id-native.WPDe7n/{rdma,auto}/result.log` |
| Old replica Prepare and Publish return `ENOTSUP` on all three TCP OSDs; current protocol still passes Prepare verification | `heavyweight-legacy-wire.vq0QdU/result.log` |

## Regression evidence for the Immutable remap guard

On `d87358bf` plus the remap guard, the Monitor preserves the shared PG
creation notification but rejects an Immutable PG remap through that same
entry point. `go test -race -count=1 ./placement ./server` from `src/monitor`
passed; `server` had no test files. The regression checks that rejected
notifications preserve both placements, core assignments, and map versions.

Initial placement is allocated when the pool is created. The rebalance and
OSD state-change schedulers bypass Mutable membership scheduling for
Immutable pools; OSD-down notification only changes health and map versions.
The member-change completion and election-remap handlers reject replacement
for Immutable pools. The decision path also rejects a PG with a pending
replacement list and accepts only V1's fixed placement epoch.

Pool creation reserves the ID under the pool-map lock, before provisioning or
persisting the pool. Four concurrent Immutable create requests returned four
distinct IDs backed by four matching etcd records, including with a race-enabled
Monitor (`heavyweight-pool-id-race.nvALKo/result.log`).

| Gate | WSL lab under the sibling `.cache` directory |
| --- | --- |
| Three-replica TCP Prepare verification, public API, and automatic interrupted-delete recovery | `heavyweight-election-resume-tcp.OOFe7Z/result.log` |
| Rebuilt native Monitor and SDK: forced Soft-RoCE and mixed Auto public API and automatic interrupted-delete recovery | `heavyweight-election-native.IFfO82/{rdma,auto}/result.log` |
| Latest Monitor with existing JuiceFS test binaries: Object, encrypted Object, cancellation, and foreground memkv filesystem over TCP and forced Soft-RoCE | `heavyweight-election-juicefs.S7KBnT/{tcp,rdma}/result.log` |
| Three-replica TCP: real OSD copy, Delete before Publish, and late payload Prepare rejected by every replica | `heavyweight-repair-tombstones.FBcUhR/result.log` |
| Three-replica TCP: gated Delete on preferred and non-preferred replicas, with separate checks for pending visibility and durable terminal absence | `heavyweight-terminal-preferred.hJs2xp/result.log`, `heavyweight-terminal-fallback.N0uIy3/result.log` |
| Three-replica TCP: Delete completes while Monitor-issued repair is held before target Prepare | `heavyweight-live-repair-gate.eh3CSW/{run.sh,gate.py,result.log,held-decision.json,deleted-decision.json,reply}` |

The copy-before-Publish case checks Read, Stat, and List after a test-issued
copy and replay. Separately, the gated case holds the real background repair
payload on its way to the rejoining target. The decision has pending repair
while held; Delete completes before release, and the target rejects the late
Prepare with `ESTALE`. A subsequent public read still returns NotFound.

A separate JuiceFS filesystem test was rebuilt with a Go overlay registering
the mount command's `DeleteSlice` callback. After unlink, the test polls the
real Immutable backend until no slice blocks remain in the file's namespace.
It passed on TCP (`heavyweight-juicefs-reclaim.t95B9g/result.log`) and forced
Soft-RoCE (`heavyweight-juicefs-reclaim-rdma.LOuddy/result.log`). This checks
logical object removal, not FUSE behavior or physical space reclamation.
These labs reuse the existing AIO OSD build; they are not hardware qualification.

The current RDMA backend also passed `TestLiveCloseWhilePeerPaused` and
`TestLiveDeadlineThenResume` with `-race -tags omnistore_rdma` on Soft-RoCE
(`heavyweight-election-lifecycle.0hKGn9/{close,deadline}/result.log`).
Go marshals the request before starting the background call. The native C ABI
parses the bytes into an owned Protobuf message before queueing work; the
request survives a caller timeout through the native queue or completion
closure. The Go worker copies native response bytes before freeing them, and
only the caller unmarshals into the public response. Close stops admission,
signals native stop, waits for Go calls, then joins and destroys the native
worker. The Go race detector does not instrument native DMA memory.

At the SDK boundary, Close marks the client closed and cancels and joins its
Chasing worker before shutting down the shared DataRPC. The durable repair
handoff remains with Monitor. TCP closes idle connections and closes in-flight
connections when their calls release them; it does not join those callers.
Monitor gRPC has no persistent connection owned by the SDK: each call closes
its own connection on return.

## Regression evidence for `46e24a27`

The following WSL labs used SDK and Monitor binaries rebuilt from `46e24a27`
with the existing OSD build (`heavyweight-amd64.aaHUZZ`). Labs sit under
the repository's sibling `.cache` directory. They are separate from the
historical results later in this document.

| Gate | Evidence |
| --- | --- |
| Go SDK and Monitor placement race tests | `heavyweight-46e24a27-race.Mpm0PL/{sdk,placement}.log`; `go test -race -count=1 ./...` from `sdk/go`, and `go test -race -count=1 ./placement` from `src/monitor` |
| Zero, one and two durable prepares before writer SIGKILL; no read/list exposure and same-content retry | `heavyweight-46e24a27-prepare{0.kagCnP,1.JNTLoI,2.AXZF4k}/result.log` |
| Commit acknowledged before Publish, then writer SIGKILL; lost Commit reply | `heavyweight-46e24a27-crash.PtvWQT/result.log`, `heavyweight-46e24a27-07398406-lost-reply.A4600a/result.log` |
| All successful Prepare replies discarded; verified commit, idempotency, and direct readback from every replica | `heavyweight-46e24a27-lost-prepare.xG0Gox/result.log` |
| Default full-copy policy rejects an offline replica and succeeds after original-disk rejoin | `heavyweight-46e24a27-fullcopy.kFq6bQ/result.log` |
| Client Chasing; Delete wins against a gated late Chasing Publish | `heavyweight-46e24a27-current-chasing.6Rka5i/result.log`, `heavyweight-46e24a27-chasing-delete.4u4fwj/result.log` |
| Monitor repair handoff survives restart and original-disk OSD rejoin | `heavyweight-46e24a27-partial-live.5dzxMC/result.log` |
| Mixed Auto: two-copy Put acknowledged, writer SIGKILL, offline read, Monitor restart, verified readback of all replicas | `heavyweight-46e24a27-mixed-write-kill.F6jhc3/result.log` |
| Delete fences late replica Publish; late repair completion cannot overwrite the etcd tombstone | `heavyweight-46e24a27-delete-interleave-current.FY8scY/result.log`, `heavyweight-46e24a27-repair-cas.AYP41E` |
| Real OSD-to-OSD repair copy succeeds, then Delete fences repair Publish | `heavyweight-copy-delete-interleave.KpoKgs/result.log`; `46e24a27` plus the test-only extension to `delete-before-publish` |
| TCP: local tombstones reject late payload Prepare while Monitor still reports COMMITTED; pending Delete rejects Put and resumes after restart | `heavyweight-46e24a27-tcp-delete-retry.ZE5wB0/result.log` |
| Original-disk restart of all three OSDs preserves both pool payloads and the tombstone after leader election | `heavyweight-46e24a27-all-restart.G8xHDf/result.log` |
| Legacy index backfill fails closed while offline and succeeds after same-disk upgrade | `heavyweight-46e24a27-legacy-migrate.8lP41G/result.log` |
| Native Soft-RoCE and mixed Auto: cross-PG public API and automatic interrupted-delete recovery | `heavyweight-46e24a27-native-api.j5R6WC/{rdma,auto}/result.log` |
| Two conflicting writers and stale-epoch removal rejected by Monitor and each OSD | Unconditional checks in `TestLiveHeavyweightPublicAPI`; the native logs above and `heavyweight-mutable-mutations.qFg4zc/result.log` for TCP |
| All three TCP endpoints changed and old endpoints refused connections; the original SDK instance verified readback | `heavyweight-46e24a27-relocation.4QXosN/result.log` |
| Native RDMA deadline then reuse, and Close with a paused peer, both with Go race detection | `heavyweight-46e24a27-native-deadline.Qe7ILt/result.log`, `heavyweight-46e24a27-native-close.K6YXKl/result.log` |
| JuiceFS Object, encrypted Object, cancellation, and foreground memkv filesystem | `heavyweight-46e24a27-juicefs.uL4v0Q/{tcp,rdma-explicit.v65G6t}/result.log` |
| Same-client Mutable reads and new writes after cached Leader SIGKILL | `heavyweight-mutable-post-failover-write.XxG2sk/result.log`; `46e24a27` plus the test-only extension to `TestLiveMutableCachedLeaderFailover` |

The cluster fixtures retain their `run.sh`. Native Go binaries were built with
`-tags omnistore_rdma`; the RDMA-only JuiceFS lab used
`OMNISTORE_SDK_DATA_TRANSPORT=rdma`. Neither the TCP-only Prepare integration
test nor the default TCP JuiceFS configuration is a valid RDMA-only test.

The repair/delete evidence covers the etcd decision transaction, a real copy
followed by Delete before publication, and a late payload Prepare sent to
already-tombstoned targets. The latter uses the same `CLIENT_PREPARE` handler
as OSD-to-OSD repair. The historical labs in this section did not pause an
in-flight Monitor-issued copy; the newer gated lab above covers it. The
JuiceFS foreground fixture
does not register the background `DeleteSlice` callback, so it does not prove
background reclamation. These are Soft-RoCE/AIO function tests, not physical
RDMA, NVMe, power-loss, FUSE, or performance qualification.

## SDK Layout and Mutable Write Path

```text
sdk/go/
  client.go, options.go           Public API, lifecycle, pool dispatch
  internal/immutable/             Direct replication, Chasing, Read/Stat recovery
  internal/mutable/               Mutation encoding, Raft retry policy and List merging
  internal/routing/               Shared map cache, placement, leader and decision RPCs
  internal/transport/             Shared DataRPC, retry and endpoint health
    datatcp/, datardma/             TCP and native RDMA backends
    monitorgrpc/                   Monitor control-plane RPCs
  replicaverify/                  Monitor adapter to the same DataRPC
src/monitor/placement/            Immutable decisions and restart repair
src/chunkserver/pg/immutable/     Local records, payload and OSD-to-OSD repair
```

Mutable stays in the SDK's leader-aware path rather than acquiring a second
transport, cache, or Raft implementation. Mutable writes map the object to a
PG, resolve its Raft leader, and send one write through DataRPC. The leader
owns replication and commit; the SDK does not fan out Mutable writes or
blindly replay a mutation with an unknown outcome.

## Current Semantics

- `PutChunk` on Immutable pools uses fixed placement. By default it requires
  every replica to durably prepare and publish. An explicit Monitor pool
  `immutable_min_copy` below the replica count permits partial confirmation
  only with durable server-side handoff. Retrying an already committed identity
  resumes publication and can refill replicas missing its payload.
- Immutable `Delete` hands the operation to Monitor, which persists the intent
  before sending replica removals. Success requires durable local tombstones
  on every fixed replica. Monitor resumes pending removals after client or
  Monitor restart; a failed response does not imply the delete was rolled back.
- Normal Immutable reads and stat select an eligible replica from the cached
  placement without a `get_leader` RPC. After a retryable data RPC failure,
  they use the Immutable fallback instead of the generic leader retry. The
  fallback checks the Monitor decision and verifies backup payloads before
  returning them. A tombstone prevents the fallback from returning stale data.
  If every replica is prepared but not published, a reader can use the
  committed identity to retry publication without the original payload or
  writer. Mutable reads and writes retain Raft semantics.
- Immutable `ListChunks` uses the Monitor index once the pool is ready.
  Commit adds the name before Publish; the final durable delete acknowledgement
  removes it. Unmigrated pools use the primary-published view until explicit
  backfill succeeds.
- After partial confirmation, the SDK can chase missing replicas with one
  bounded task per client. Monitor owns restart recovery. Dynamic Immutable
  membership is not supported; the default MinCopy still equals MaxCopy.

### Routing and transport

The direct-read SDK changes were verified in isolated WSL clusters using
fresh test binaries and existing OSD binaries:

| Case | Lab under `../.cache/` |
| --- | --- |
| TCP public API, cross-PG pagination, no `get_leader` on Immutable Read/Stat, corrupt backup reply and preferred replica exit | `heavyweight-no-leader.aAGDfv/result.log` |
| Public API and cross-PG pagination with native Go RDMA and mixed Auto | `heavyweight-direct-native.pSTkPx/{rdma,auto}/result.log` |
| JuiceFS Object, encrypted Object, cancellation and memkv Filesystem using the changed SDK | `heavyweight-direct-juicefs.hnmJ9G/{tcp,rdma}/result.log` |

The native runs used Soft-RoCE, not physical RDMA, and did not inject a
replica exit. The JuiceFS filesystem result covers foreground operations;
the RDMA run logged an unsupported background slice deletion message and
does not verify slice reclamation or FUSE.


Mutable requests map an object to its PG, then use the cached Raft leader
or discover a replacement. Writes complete through Multi-Raft, not the
Immutable decision store. Immutable puts resolve the PG's fixed replica set
from the same cache and send payloads directly to its members; the nominal
primary is not a payload relay. DataRPC temporarily suppresses an endpoint
after a connection failure before submission. The next eligible request
probes it after cooldown. An unknown outcome is not a connection failure
and does not authorize generic retry or cross-transport replay.

Routing and transport audit (requirements XIV–XVI):

| Invariant | Verification |
| --- | --- |
| An older Cluster Map cannot replace or renew a newer cached map | `TestClusterMapRefreshDoesNotReplaceNewerTopology` injects an older reply and asserts that both the map and its expiry are preserved. |
| Invalidation fences an in-flight metadata reply | `TestClusterMapDiscardsResponseCrossingInvalidation` invalidates the pool while the Monitor reply is in flight. |
| RDMA cooldown does not blacklist TCP, and recovery is probed on demand | `TestDataRPCEndpointCooldownAndProbe` checks call counts across failure, cooldown expiry and recovery using synthetic backends; it is not a real-link probe. |
| An endpoint replacement does not inherit cooldown | `TestDataRPCEndpointReplacementDoesNotInheritCooldown` changes the address tuple and verifies immediate contact and stale-state pruning. |
| An ambiguous write is not replayed on another transport | `TestDataRPCFallbackOnlyBeforeSubmission` and `TestDataRPCEndpointCooldownAndProbe` exercise transport classification; the TCP lost-reply lab separately exercises recovery at the Immutable protocol layer. |
| A stale Mutable Leader cache does not require a new SDK instance | `TestLiveMutableCachedLeaderFailover` passed on TCP in `heavyweight-mutable-failover-current.HrPZB3/result.log`; election consumed more than one caller invocation. |

Pangu's published design motivates client-side payload fanout and separating
placement from data transfer. The fixed-placement, SHA-256 identity and etcd
decision protocol are OmniChunkStore choices for create-only objects, not a
claim about Pangu's append protocol. See [Immutable Replication](immutable-replication.md).

Public references:

- [More Than Capacity: Performance-oriented Evolution of Pangu in Alibaba](https://www.usenix.org/conference/fast23/presentation/li-qiang-deployed)
  (FAST 2023): reference for client-side replication and replica chasing.
- [When Cloud Storage Meets RDMA](https://www.usenix.org/conference/nsdi21/presentation/gao)
  (NSDI 2021): reference for RDMA in cloud storage, not for the Immutable
  commit protocol or proof of this implementation's performance.

FAST 2023 §3.1.2 and §3.3 describe heavyweight clients and recovery from
storage jitter, including `2 × MinCopy > MaxCopy` for Pangu Chasing
(Figure 4), delayed backup reads, and server blacklists with probes.
OmniChunkStore instead uses a durable decision per create-only identity,
sequential read fallback with integrity checks, and per-transport endpoint
cooldown with on-demand probing. It does not implement Pangu's adaptive
hedging or its two server blacklists.

OmniChunkStore uses the same SDK routing and transport layers for both pool
types, but only Immutable uses client replication. MinCopy is an admission
threshold, not a commit decision; etcd records the decision and repair
handoff. Neither these semantics nor the local tombstone format are claims
about Pangu's internal implementation.

## Acceptance boundaries

### Current acceptance evidence and limits

| Gate | Current worktree evidence under `../.cache/` |
| --- | --- |
| Default MaxCopy admission rejects an offline replica and leaves a hidden reservation | `heavyweight-fullcopy-current.YicozZ/result.log` checks the write error, decision state, Read and Stat. |
| Backup Read after actual preferred-replica exit; corrupt backup rejection and stale-epoch fencing | `heavyweight-backup-current.VVBOni/result.log` (TCP). Normal OSD reads also validate the stored digest in `src/chunkserver/pg/immutable/pg.cc`. |
| Existing published objects survive same-disk upgrades without mixed-version writes | `heavyweight-legacy-current.2noiF6/result.log` checks failed offline index backfill, delayed readiness, then successful backfill, read, List, retry, conflict and Delete. |
| Go race detection, non-native SDK and Monitor | `heavyweight-source-budget-race.Al6KI6/{sdk,monitor}.log` |
| Native SDK with Go race detection: Close against a stopped peer and reuse after a deadline | `heavyweight-native-lifecycle-current.PtqNBq/{close,deadline}/result.log` (Soft-RoCE only; not a C++ memory-safety check) |
| TCP: Prepare and Commit responses dropped after the receiver executes the operation | `heavyweight-lost-reply-current.Vo81IO/result.log` |
| TCP: Delete before repair publication on a rolled-back replica | `heavyweight-repair-delete-loopback.B7FyNJ/result.log` |
| TCP: client Chasing publishes a delayed replica; a separate run rejects the late publish after Delete | `heavyweight-chasing-normal.vRKhwE/result.log`, `heavyweight-chasing-delete-official.9jicF6/result.log` (both pools configured through `--immutable-min-copy 2`) |

- `TestLiveHeavyweightPublicAPI` now exercises empty and 4 MiB objects through
  put, byte-for-byte readback, Stat, Delete and post-delete Stat. It passed
  on TCP, forced Soft-RoCE and mixed Auto, together with the dual-pool API
  and cross-PG pagination (`heavyweight-sdk-sizes.YDrUHN/result.log`,
  `heavyweight-native-sizes.4h4dBe/{rdma,auto}/result.log`).
- Mixed Auto MinCopy=2 passed with one replica offline, writer SIGKILL
  immediately after acknowledgement, Monitor restart, and original-disk
  rejoin. The durable repair handoff survived restart and cleared after
  convergence (`heavyweight-mincopy-source-budget.FNIjr4/`).
- Mixed Auto interrupted Delete passed with one offline OSD, Monitor restart,
  and original-disk rejoin without a client retry. Read returned NotFound and
  recreating the object was rejected (`heavyweight-delete-source-budget.v8cL8X/result.log`).
- TCP writer crash matrix passed at 0, 1, 2 and all durable prepares before
  commit and after commit before publish (`heavyweight-crash-source-budget.2iUHKh/result.log`).
  Uncommitted data stayed hidden; a fresh client recovered committed data.
- TCP/AIO all-OSD SIGKILL and original-disk restart preserved the two pool
  payloads and an Immutable tombstone with Monitor left running
  (`heavyweight-restart-source-budget.fLNzmV/result.log`).
- Existing JuiceFS test binaries passed Object, encrypted Object,
  cancellation and memkv Filesystem against the current Monitor on TCP and
  forced Soft-RoCE (`heavyweight-juicefs-source-budget.RgkOTT/tcp/result.log`,
  `heavyweight-juicefs-forced-rxe.jSY6ds/result.log`). The adapter selects
  RDMA through `OMNISTORE_SDK_DATA_TRANSPORT=rdma`, not a URL parameter.
  The fixture checked logical slice cleanup, not FUSE or physical reclamation.
- Legacy compatibility evidence describes offline backfill, not mixed-version
  writers. Interrupted reservations deliberately retain their identity and
  stay invisible until a matching retry or Delete; automatic expiry or
  reusing a reserved identity with a different payload is not supported.

### SDK module-split checkpoint

The following results use SDK test binaries rebuilt after extracting
Immutable Read/Stat recovery and the leader-routed list merge. The Monitor
binaries include the final-delete-acknowledgement index transaction; the OSD
binary was reused because these changes did not modify OSD code.

| Gate | Evidence under `../.cache/` |
| --- | --- |
| Three-replica TCP public API, Mutable List, Immutable cross-PG pagination, and injected corrupt backup response | `heavyweight-list-boundary.XluQYj/result.log` |
| TCP, forced Soft-RoCE and mixed Auto: pending delete, Monitor restart, OSD rejoin on original disk, and no client Delete retry | `heavyweight-list-boundary.XluQYj/result.log`, `heavyweight-split-native.iutJ4J/{rdma,auto}/result.log` |
| JuiceFS Object, encrypted Object, cancellation, parallel reads, empty and maximum-sized objects, foreground Filesystem with memkv | `heavyweight-split-juicefs.hdLOIR/{tcp,rdma}/result.log` |

The JuiceFS runs do not establish FUSE behavior or background slice
reclamation (both logged an unsupported slice deletion message). The WSL
native runs do not establish physical RDMA, NVMe, or power-loss durability.
The final SDK module split has not yet been rerun through every historical
crash, repair, and migration fixture. The public client owns request dispatch
and the shared execution loop. The Mutable package owns write/delete RPC
construction, Raft retry classification, and list-page merging.

Additional validation on `bc481c04` with the current integration assertions:

| Check | Evidence under `../.cache/` |
| --- | --- |
| TCP: previously prepared but uncommitted payload remains hidden throughout a gated delete | `heavyweight-uncommitted-delete.AMchHF/result.log` |
| TCP: rebuilt Monitor and SDK verify both pool payloads and an Immutable tombstone after all three OSD processes are killed and restarted on their original disks | `heavyweight-bc481c04-restart.fv9Gm5/result.log` |
| Go race runs: `go test -race -count=1 ./...` from `sdk/go` and `go test -race -count=1 ./placement` from `src/monitor` | `heavyweight-bc481c04-race.walR7s/{sdk,placement}.log` |
| TCP: retry policy boundary, dual-pool API, Prepare verification, and automatic interrupted-delete recovery | `heavyweight-retry-boundary-recovery.I5w401/result.log` |
| TCP: verified backup data reuses caller storage; all-corrupt replies leave it untouched. The same test fails with the pre-fix SDK client supplied through an overlay. | `heavyweight-verified-buffer.dIJhNo/result.log`, `heavyweight-buffer-negative.v05PTT/result.log` |
| Three-replica forced Soft-RoCE and mixed Auto: current SDK public API and interrupted-delete recovery | `heavyweight-buffer-native.vMt9gz/{rdma,auto}/result.log` |
| JuiceFS Object, encrypted Object, cancellation, and memkv Filesystem with a `DeleteSlice` test callback, rebuilt against the current SDK for TCP and forced Soft-RoCE | `heavyweight-buffer-juicefs.Ivaku3/{tcp,rdma}/result.log` |
| Mixed Auto: pool created with `--immutable-min-copy 2`; writer killed after acknowledgement; Monitor restart preserves the repair handoff and original-disk rejoin converges | `heavyweight-mincopy-official-mixed.2VEKMD/{result.log,committed.json,restarted.json,repaired.json}` |
| TCP: client Chasing, interrupted publication and Delete fencing | `heavyweight-buffer-chasing-delete.U6KhOw/result.log` |
| TCP: the same Mutable client recovers reads and new writes after its cached Leader is killed | `heavyweight-buffer-mutable-failover.9pQXC9/result.log` |

The JuiceFS overlay checks logical slice disappearance, not FUSE behavior or
physical space reclamation. The native cluster replay does not inject corruption.

| Requirement | Evidence and limits |
| --- | --- |
| Unified SDK and unchanged Mutable Raft | `TestLiveHeavyweightPublicAPI` uses one client for both pools; `TestLiveMutableCachedLeaderFailover` stops the cached leader; the all-OSD restart probe verifies both payloads and an Immutable tombstone. |
| Immutable durability and publication | Direct Prepare, independent Monitor verification, and the decision CAS are exercised in the protocol, writer-exit, reply-loss, and mixed repair labs below. Missing replicas are not counted toward MinCopy. |
| Visibility and integrity | TCP public API covers Read, Stat and List before commit and after publication. The mixed repair lab checks List after rejoin. The corruption lab checks both fallback to good bytes and `ErrCorrupt` with no bytes when all reachable replies are corrupt. |
| Transport and routing | TCP, forced Soft-RoCE and mixed Auto have live evidence. The relocation lab checks one SDK instance across Monitor-published TCP port changes. `TestDataRPCEndpointReplacementDoesNotInheritCooldown` separately checks cooldown isolation and expiry. |
| Compatibility | The upgrade lab opens legacy disks and retains access to published records. It does not establish support for mixed-version writers, dynamic Immutable membership, or reservation expiry. |

New Immutable pools start with a ready index. For an existing pool, stop all
legacy writers, upgrade Monitor and OSDs, then run:

```sh
omnistorectl --monitor <address> --timeout 5m pool backfill-list-index <pool-id>
```

Backfill scans published names on every PG primary and committed Monitor
decisions. Revision checks prevent concurrent delete intent from recreating
an index row. Failed scans leave the pool on its existing List path; the
command can be retried. Indexed pages use bytewise names and an exclusive
marker, not a cross-page snapshot. An unmigrated pool still reports an
explicit error on primary outage instead of returning an incomplete page.

## Live Validation

| Indexed List validation | TCP lab under `../.cache/` |
| --- | --- |
| Cross-PG page, primary outage, delete intent, Monitor restart | `heavyweight-indexed-list-tcp.0Nu825` |
| Legacy writer, failed migration with no ready marker, same-disk retry | `heavyweight-legacy-list-migrate.fpJWEo` |
| Writer killed after Commit before Publish, List then read recovery | `heavyweight-indexed-crash.jWrrKh` |
| Commit response lost, indexed visibility, same-content retry | `heavyweight-indexed-lost-reply.2mTGRc` |
| JuiceFS Object and memkv Filesystem using the indexed SDK | `heavyweight-indexed-juicefs.d4Q73m/tcp` |

The same JuiceFS Object, encrypted Object, cancellation, and `memkv` Filesystem
tests passed with the explicit Soft-RoCE test overlay; see
`heavyweight-indexed-juicefs.d4Q73m/rdma/result.log`. These runs predate the
Monitor's 2 MiB list-response budget. `go test -race ./placement` (from
`src/monitor`) separately covers the budget with 40 long names in embedded
etcd, checking exclusive continuation and ordered results without omissions.
The integration runs do not cover FUSE, slice reclamation, or physical RDMA.

#### Replay against `07398406`

Each row passed with a rebuilt Monitor, including the list-response budget,
and existing OSD binaries. SDK tests were rebuilt from this revision; JuiceFS
reused the indexed client test binaries from the preceding runs.

| Three-replica scenario | Evidence under `../.cache/` |
| --- | --- |
| TCP: client killed after Commit, before Publish | `heavyweight-07398406-crash.hfTUZd/result.log` |
| TCP: lost Commit response and same-content retry | `heavyweight-07398406-lost-reply.uDlF0X/result.log` |
| TCP: primary outage, indexed delete visibility, Monitor restart and autonomous delete completion | `heavyweight-07398406-list-delete-explicit.K3Yz9d/result.log` |
| Native SDK: forced Soft-RoCE and mixed TCP/RDMA Auto, both pool types | `heavyweight-07398406-native-explicit.u2bpzk/{rdma,auto}/result.log` |
| JuiceFS Object, encrypted Object, cancellation and memkv Filesystem | `heavyweight-07398406-juicefs.DPCTIH/{tcp,rdma}/result.log` |
| Mixed Auto: MinCopy=2 write acknowledged, writer and Monitor killed, original disk rejoins and repaired data verified | `heavyweight-07398406-mixed-repair.WLYHwL/result.log` |

The subsequent working-tree build (including backfill validation) passed the
legacy disk upgrade and retry in `heavyweight-legacy-validation.MqCnJ9/result.log`
and the all-OSD TCP process crash in
`heavyweight-current-all-restart.IzyxSZ/result.log`. The latter reused OSD
binaries and original lab disks; it verifies both acknowledged payloads and a
tombstone after restart, not durability across machine power loss.

#### Additional working-tree checks

| Scenario | Evidence under `../.cache/` |
| --- | --- |
| Cross-PG pagination explicitly enabled | `heavyweight-current-cross-pg.kPtsMk/result.log` (TCP); `heavyweight-native-cross-pg.QK816q/{rdma,auto}/result.log` (`07398406`) |
| Writer killed after zero, one, or two durable prepares, before Commit | `heavyweight-zero-prepare.VMeUOw/result.log`; `heavyweight-partial-prepare-matrix.Gyk1Su/{1,2}/result.log` |
| Client Chasing completes publication; Delete fences delayed Chasing | `heavyweight-current-chasing.0Lr2AW/result.log`; `heavyweight-current-chasing-delete.oIgSXZ/result.log` |
| Delete fences a delayed read-repair publish | `heavyweight-current-delete-repair.WarwK3/result.log` |
| Mutable cached leader loss; the same SDK recovers on its second read call | `heavyweight-mutable-failover-loopback.H1cjEY/result.log` |
| Stat after Commit but before Publish | `heavyweight-stat-before-publish.7pYErz/result.log` |
| Injected Stat unknown outcome and missing payload reads | `heavyweight-committed-unavailable.XbNL7G/result.log` |



On top of `ec9ec112`, `heavyweight-delete-auto-monitor-restart.6lzpsI`
(`run.sh`, `result.log`) passed on three isolated TCP OSDs with a race-enabled
SDK. `TestLiveHeavyweightPublicAPI` exercised two Immutable PGs with page size
two (`OMNISTORE_IMMUTABLE_TEST_CROSS_PG=1`), exclusive markers, and prepared and
deleted entries omitted. After the primary was killed, the backup returned
verified data and List returned an error with no partial page. The incomplete
delete fenced a duplicate Put. After restarting Monitor and rejoining the OSD
on its original disk, `TestLiveHeavyweightResumeDelete` observed `DELETED`
without issuing Delete, then verified `Stat` and `PutChunk` stayed fenced.

The delete-intent worktree on top of `367bffc9` was exercised in WSL/AIO:

| Case | Topology | Lab directory under `../.cache/` |
| --- | --- | --- |
| Mutable and Immutable public API in one SDK | TCP | `heavyweight-public-final-tcp.TrIQouP9` |
| Client killed after partial-copy write; Monitor restart and full replica readback | Soft-RoCE | `heavyweight-final-rdma-forced.HuxKQapY` |
| Same partial-copy recovery | two dual-transport OSDs, one TCP-only | `heavyweight-final-mixed.pVocLtLL` |
| Interrupted delete, Monitor restart, offline member rejoin, no client retry | TCP | `heavyweight-auto-delete-tcp.xnG63626` |
| Client-only Chasing, direct primary readback | TCP | `heavyweight-chasing-tcp.bnA4QYxS` |
| Delete completes while client Chasing is paused before Publish | TCP | `heavyweight-chasing-fenced-tcp.U7OwAkBd` |
| JuiceFS Object, encrypted Object, cancellation, and in-memory-metadata Filesystem | TCP | `heavyweight-juicefs-current-tcp.UioT717h` |
| Same JuiceFS cases, including parallel reads without SDK retry | Soft-RoCE | `heavyweight-juicefs-rdma-explicit.4wSqIW9l` |
| Mutable cached leader killed; same client reads acknowledged bytes on its third call | TCP | `heavyweight-mutable-failover-tcp.Enkrjy79` |
| All three OSDs killed and restarted on original disks; both payloads and the tombstone survive | TCP | `heavyweight-final-all-restart.s77nj5oU` |

The Chasing labs use a Go build overlay to disable Monitor background repair
only for the lab. JuiceFS Filesystem does not cover FUSE or background slice
reclamation. The unmodified JuiceFS test adapter leaves `DataTransport` unset
and thus uses TCP. The pure RDMA lab sets `DataTransport: "rdma"` on both the
adapter and the standalone parallel-reader fixture via a build overlay. The
all-OSD restart probe first observed Mutable unavailable during its election,
then verified persistence on its second invocation.

These labs do not establish online Immutable membership transitions: placement
epoch remains fixed in V1. Uncommitted reservations are not automatically
expired or reused. The fallback read is sequential, not a hedged read. Software
RDMA/AIO results do not establish physical RDMA/NVMe behavior.

Isolated three-OSD AIO clusters in WSL exercised `MinCopy=2`,
`MaxCopy=3` with the actual primary offline. `PutChunk` returned success
and the test client immediately received SIGKILL. A separate SDK process
read the expected range and returned the expected size from `Stat` before
the primary returned. After SIGKILL and restart of Monitor, the persisted
handoff still contained the missing primary. When that OSD restarted,
Monitor completed repair and direct reads from each OSD matched the payload.
The test used `TestLiveImmutablePrimaryReadRepair` phases `ready`,
`write-kill`, `offline-access`, and `verify`. This exercises server handoff,
not successful completion by the client Chasing worker. The same scenario
passed on TCP, Soft-RoCE, and mixed TCP/Soft-RoCE (`auto`, two dual-transport
OSDs and one TCP-only OSD). This is not a physical RDMA/NVMe result.

### Regression checkpoint: `1c4a4fda`

The following WSL labs used the same SDK test binary, including the routing
invalidation fix. Each lab retains its command script and `run.log` under
the repository's sibling `.cache` directory.

| Scenario | Test | Lab |
| --- | --- | --- |
| Three-replica TCP protocol and public API | `TestLiveReservePrepareVerify`, `TestLiveHeavyweightPublicAPI` | `heavyweight-final-tcp.eZQjG2k0` |
| Mixed TCP/Soft-RoCE, offline primary, writer killed after acknowledgement, Monitor restart and replica repair | `TestLiveImmutablePrimaryReadRepair` | `heavyweight-final-auto.jsQcQiNc` |
| TCP cached Mutable leader killed, same SDK recovered on its second read call | `TestLiveMutableCachedLeaderFailover` | `heavyweight-final-failover.ZDhAtGrN` |

These are AIO labs, not measurements of physical NVMe or RDMA hardware.

### Stat visibility follow-up

When no replica can answer Stat, the SDK consults the Monitor decision.
Reserved and deleted objects return NotFound, as with Read; an unknown
decision or failed lookup does not turn a replica error into NotFound.

- `heavyweight-stat-fixed.e7NgqWP5`: three-replica TCP protocol and public API
  passed, including Read, Stat and List before commit and publication recovery.
- `heavyweight-offline-stat.HzJmhNsO`: with default all-replica confirmation
  and the primary offline, a failed write stayed Reserved, Read returned no
  data and Stat returned NotFound. A same-content retry after rejoin passed
  per-replica readback.
- `GOPROXY=off go test -race ./...` passed in `sdk/go` (`sdk-race.log` in the
  first lab). This does not replace native RDMA integration.

### Backup-read and JuiceFS follow-up

- `heavyweight-corrupt-backup.PKZcDkaG`: three TCP replicas with the race
  detector on the SDK API test. The test backend refuses reads to the primary
  and corrupts a successful reply from the first secondary. The SDK rejects
  that reply and returns the original bytes from the other secondary. This
  injects response corruption, not on-disk corruption.
- `heavyweight-all-corrupt-backup.LoXdy5jB`: the expanded TCP test also
  corrupts both secondaries' responses and verifies `ErrCorrupt` with no
  returned payload. The SDK test ran with the race detector enabled.
- `heavyweight-stat-juicefs-tcp.rNzkFXKU` and
  `heavyweight-stat-juicefs-rdma.gOJoxrpl`: the JuiceFS Object, encrypted Object,
  cancellation, and `memkv` Filesystem cases passed after the Stat change and
  before the backup-read fallback change. The Soft-RoCE build explicitly sets
  the transport via the test overlay; neither run covers FUSE or background
  slice reclamation.

### Recovery and transport follow-up

| Current SDK scenario | Result | Lab |
| --- | --- | --- |
| Single-replica Immutable plus three-replica Mutable public API | Prepared objects stayed invisible to Read, Stat and List; read recovered publication after commit | `heavyweight-single-stat.eN03hJAT` |
| Delete before late publication, with the primary restored from a pre-write disk image | Late publication rejected; deleted object remained unreadable | `heavyweight-final-delete-interleave.efqHZK8f` |
| SIGKILL and restart of all three OSDs on their original lab disks | Both pool payloads and the tombstone survived; the first probe hit an unavailable Raft leader, then recovered | `heavyweight-sdk-all-restart.91v9FL1D` |
| Forced native RDMA public API on three RDMA-only OSDs | Both pool APIs passed `TestLiveHeavyweightPublicAPI` without a TCP data path | `heavyweight-sdk-forced-rdma.aS0VsaBT` |
| Mixed TCP/Soft-RoCE repair using the same native SDK binary | `MinCopy=2` write acknowledged with primary offline; fresh reader survived writer SIGKILL; Monitor restart preserved pending work; rejoin cleared it and replica readback passed | `heavyweight-sdk-mixed-recovery.kgncnhVd` |
| Three-replica TCP writer killed after Prepare, before Commit | The reserved object stayed invisible; retry completed with the same identity | `sdk-heavyweight-before-commit.ZLQZ9vfK` |
| Three-replica TCP writer killed after Commit, before Publish | A fresh reader completed publication and verified the content and List entry | `sdk-heavyweight-after-commit.iF5ciATW` |
| Mixed TCP/Soft-RoCE repair with a List assertion | After rejoin and repair, all replicas returned the correct bytes and List returned the object with the correct size | `heavyweight-repair-list.R6QZTAqc` |
| TCP endpoint relocation without recreating the SDK | Same OSD identities and disks, old ports refused connections, new ports accepted them, original SDK read the exact payload. Does not distinguish TTL refresh from failure-triggered invalidation. | `heavyweight-same-sdk-relocation.QE0BpIZx` |

The original restart probe source and the lab commands are retained with the
logs. These runs cover process crashes and Soft-RoCE, not machine power loss
or physical RDMA hardware. The corrupt-reply injection above is TCP-only.

### Regression checkpoint: `b66e720c`

- `go test -race -count=1 ./...` from `sdk/go` and
  `go test -count=1 ./placement ./server` from `src/monitor` passed.
- `TestLiveImmutablePrimaryReadRepair` on TCP/AIO killed the writer after
  Commit was acknowledged but before Publish. A new process saw the persisted
  commit, read the original bytes without another Put, and verified that the
  object subsequently appeared in List.
- The `ready`, `write-kill`, `offline-access`, and `verify` phases passed
  again on pure Soft-RoCE and on the mixed cluster. The SDK used
  `OMNISTORE_IMMUTABLE_TEST_TRANSPORT=rdma` and `auto`, respectively. Both the
  SDK test binary and Monitor used `-tags omnistore_rdma` for these runs.
- The JuiceFS Object and Filesystem cases listed below passed again on TCP
  and Soft-RoCE with the `b66e720c` SDK. The RDMA lab used a build overlay
  to select RDMA explicitly; Filesystem used `memkv`, not FUSE.

### Deterministic ambiguous outcomes

On a fresh three-replica TCP/AIO cluster, run
`TestLiveImmutablePrimaryReadRepair` with
`OMNISTORE_IMMUTABLE_READ_REPAIR_PHASE=lost-prepare-reply` or
`lost-commit-reply`, then run `verify` in a separate process against the same
pool. The runs must use separate fresh pools because they reuse the same
object ID. The first fault discards all successful durable Prepare replies
at the SDK data backend boundary; Monitor verifies the replicas and commits.
The second forwards the real Commit RPC through a test gRPC proxy, discards
the successful reply, and checks that an independent SDK can resume the
committed write. The final phase verifies identity and reads bytes directly
from every member. Both scenarios passed.

### After removal of legacy writer fanout

With durable publication work recorded even for full-copy commits, a fresh
three-replica TCP/AIO run killed the writer after one replica published and
restarted Monitor using its original data directory. No SDK Put retry or
read repair ran. The verifier read the exact payload directly from all
three OSDs. See `../.cache/heavyweight-autonomous-publish.vQTHnV/result.log`.
The default full-copy acknowledgement policy is unchanged.
Separately, the existing Immutable robustness validator checked 297
operations after an OSD was killed and rejoined on its original disk;
see `../.cache/heavyweight-robustness-final.sk2hdX/result.log`.

A separate TCP/AIO crash run published to one non-preferred replica, then
required the writer to exit from `SIGKILL` (status 137). A fresh SDK verified
the committed decision, List, Stat, and exact Read bytes without replaying
Put. This does not assert that every replica had already published.
See `../.cache/heavyweight-publish-crash.4VEUqw/{run.sh,result.log}`.
The combined protocol and dual-pool API replay, including 0-byte and 4 MiB
objects, is in `../.cache/heavyweight-final-public-tcp.chIw7D/result.log`.

`TestLiveReservePrepareVerify` also passed a deterministic partial-Publish
check on three TCP/AIO replicas in WSL. After committing with all replicas
prepared, the test sends Publish to only one member. That member returns the
exact payload; the other two return `EAGAIN` without a payload. Replaying
Commit and publishing to all members then yields the exact payload on each
replica. This verifies recovery by retry, not autonomous repair of missing data.
See `../.cache/heavyweight-partial-publish.4Y9d3W/{run.sh,result.log}`. The
test binary was built from `d34052c9` plus these assertions; the OSD binary
was reused from the `aafd27e0` build.

The `omnistore-chunkserver` and `test_immutable` targets built successfully.
The C++ Immutable test and the live TCP `TestLiveReservePrepareVerify` and
`TestLiveHeavyweightPublicAPI` passed. The two `legacy-seed` / `legacy-upgrade`
phases ran against the same three disks without reformatting: the new SDK
read and listed old published data before adoption, adopted it with a
same-content Put, rejected conflicting content, and deleted it.

| Case | Lab directory under `../.cache/` |
| --- | --- |
| TCP protocol and public API | `heavyweight-clean-legacy-fence-tcp.c4qdEjNO` |
| TCP old-writer to new-server disk upgrade | `heavyweight-clean-legacy-upgrade.Lju5CyPF` |
| Pure Soft-RoCE replica failure and repair | `heavyweight-clean-rdma.cWHyloqF` |
| Mixed `auto` replica failure and repair | `heavyweight-clean-mixed.uPJQofTJ` |
| JuiceFS Object and Filesystem over TCP | `heavyweight-clean-juicefs-tcp.NszKPagz` |
| JuiceFS Object and Filesystem over Soft-RoCE | `heavyweight-clean-juicefs-rdma.6CJpCJan` |
| Same SDK public API for both pools over Soft-RoCE | `heavyweight-clean-public-rdma.TLpuNUam` |
| Same SDK public API for both pools over mixed `auto` | `heavyweight-clean-public-auto.orqysqmt` |
| CLI MinCopy, restart, and durable repair over mixed `auto` | `heavyweight-cli-mincopy.1Zg4THT5` |

The CLI MinCopy run created the pool with `--pg-size 3 --immutable-min-copy 2`
and inspected the saved configuration without modifying etcd. After Monitor
restart, it killed the primary, committed with two available members, killed
the acknowledged writer, restarted Monitor again, then verified the original
payload on all three members after repair.

The server and SDK baseline is `7954328a`. These runs used fresh three-replica
clusters with AIO disks in WSL; RDMA runs used Soft-RoCE, not physical hardware.

| Case | Result |
| --- | --- |
| `TestLiveHeavyweightPublicAPI`, RDMA-only and mixed TCP/RDMA (`auto`) | Pass |
| Same SDK instance, Mutable write/stat/read/delete followed by Immutable operations (`OMNISTORE_MUTABLE_TEST_POOL` set) | Pass on a mixed cluster |
| JuiceFS Object: `TestOmniStoreAgainstCluster`, `TestOmniStoreCancelledRequestsAgainstCluster`, `TestChunkedEncryptedOmniStoreAgainstCluster` | Pass on TCP and RDMA |
| JuiceFS `TestOmniStoreFileSystemAgainstCluster`, with in-memory metadata and real Immutable storage | Pass on TCP and RDMA |

The native Go builds use `-tags omnistore_rdma`. The mixed topology has two
dual-transport OSDs and one TCP-only OSD. The JuiceFS parallel-read tests
passed with the historical 128 MiB DMA payload pool; a 5 MiB smoke-test
configuration returned status 8 under concurrent reads. Neither run changes
the product defaults.

The filesystem test is not a FUSE mount or a background slice-reclamation
test; the RDMA run logged unsupported asynchronous slice-deletion messages.

In a separate TCP/AIO run, all three OSDs were killed after the Mutable and
Immutable writes and an Immutable delete were acknowledged. After restarting
from the original disks, with the original Monitor data, both payloads matched
and the deleted object remained unreadable and could not be recreated. The
first Mutable probe exhausted four retries while the PG lacked a Raft leader;
the next invocation succeeded. A Monitor PG state of `active` is not proof
that the Raft election has completed. The retry budget is caller-configured;
this experiment does not establish transparent single-call recovery during
election.

`TestLiveMutableCachedLeaderFailover` separately killed the actual cached
leader in a three-replica TCP/AIO cluster. The same client recovered the
acknowledged contents on its second read call. Read and Stat may retry an
ambiguous transport outcome after refreshing Mutable routing; writes and
deletes still do not replay ambiguous operations.

### Decision Raft regression on the migration worktree

The server, Monitor, CLI, SDK and JuiceFS test clients were rebuilt from
`23abbf6f` plus the migration authorization and activation-retry changes.
The earlier runs above remain historical evidence, not results from this build.

| Three-replica AIO case | Result and lab directory under `../.cache/` |
| --- | --- |
| TCP: recover a published replica rolled back to before the write | Pass, `current-ack-loss-tcp.1XMFCY` |
| RDMA-only Soft-RoCE: the same replica rollback and repair | Pass, `current-ack-loss-rxe.ISVpVx` |
| Mixed `auto`: one SDK accesses Mutable and all Immutable PGs | Pass, `current-dual-pool.r6DvUL` |
| Mixed `auto`: TCP-only member offline, MinCopy write, all replicas restart and repair | Pass, `current-mincopy-auto.pNoykT` |
| JuiceFS TCP Object and Filesystem | Pass, `current-juicefs-tcp.IdMWIU` |
| JuiceFS RDMA-only Soft-RoCE Object | Pass, `current-juicefs-rxe.9FCQMc` |

These runs cover newly created pools. They do not prove a coordinated
legacy pool cutover or physical RDMA/NVMe behavior. For the legacy pool
compatibility boundary, see `immutable-replication.md`.
