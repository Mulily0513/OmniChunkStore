# Raft Core and Driver

The standalone C++ Core owns term, vote, role, committed and applied indexes,
the logical and stable log tails, campaign generation, and the receive and
send snapshot protocol states. It produces vote and append headers, tick and proposal
decisions, follower conflict and leader batch plans, recovery ranges, and storage/apply
tasks. The Driver supplies clock readings, term and peer progress lookups, decoded
configuration changes, and I/O completions. The Core owns the active current and
incoming voter IDs used for elections, durable commits, and lease reads.

```mermaid
flowchart TD
    PG[Mutable PG] --> Driver[Raft Driver]
    Shard[Shard work poller, tick and heartbeat batching] --> Driver
    Driver --> Core[Raft Core]
    Driver --> RPC[Raft RPC adapter]
    Driver --> Storage[DiskLog and KV WAL]
    Driver --> Apply[State machine Apply]
```

The Driver remains implemented by `raft_server_t`. Its apply, storage, and
snapshot execution paths are in `raft_apply.cc`, `raft_storage.cc`, and
`raft_snapshot.cc`. The RPC adapter translates Core values to the existing
protobuf messages. The Shard scheduler advances registered Drivers and groups
heartbeat requests by peer. Heartbeat eligibility and deadlines are evaluated
before the Shard batches requests, not by the Shard itself.

## Interfaces and Ownership

`core/raft_core.h` defines the production Core API. `tick`, `propose`,
`prepare_vote`, `prepare_append`, `plan_follower_append`, `plan_leader_batch`, and
`plan_recovery` return decisions or typed work. There is no shared Ready queue:
log writes, Apply, checkpoints, elections, and snapshot transfers each have a
specific completion entry point and fence. The Core stores no protobuf messages,
client callbacks, or payload buffers.

`raft.h` defines the Driver entry points, including `raft_write_entry`,
`receive_vote`, `append_entries_to_buffer`, the snapshot receivers, and `stop`.
The Driver owns the Core and log adapter; `mutable_pg` and the Shard's execution
index hold Driver references. `raft_log` and `disk_log` still own the cached entry
objects, physical index cursor, and log format. The state machine implements
business I/O; request submission and read admission use a narrow request
interface, not Raft fields.
All Core state is advanced on the owning SPDK thread. RPC callbacks hold request
buffers and use weak Driver references on return; local I/O that must finish
before log close participates in the Driver drain.

`pg_group.*` registers and unregisters Drivers and shares the RPC client. Each
Shard has one work poller for AppendEntries, Apply and proposal draining (with
the existing 100 µs proposal fallback), plus its existing tick/heartbeat
poller. The scheduler holds a stable Driver list across completion callbacks;
it rebuilds the list only when the registration index changes. No per-PG
pollers are needed for those paths. Inbound batch heartbeats take the normal PG
AppendEntries path. Outbound batches
collect the eligible headers from `take_heartbeat` and send one RPC per peer
per Shard, not one RPC per PG.

## Execution Paths

- **Election.** A formal campaign sends requests after its self-vote and term
  have reached the KV WAL and device flush. Granted formal votes follow the
  same persistence rule. PreVote leaves HardState unchanged. RPC completions
  check the originating campaign generation. The Core owns the per-campaign
  ballot set and tallies each voter once per applicable quorum. A new generation
  discards all votes from the previous campaign.
- **Replication and Apply.** The Core scans the incoming terms against the local
  prefix. It rejects missing retained terms and committed conflicts, and selects
  the first uncommitted index to truncate or append. The Driver looks up terms,
  maps the plan to the existing RPC reply, and runs the I/O. The Core issues
  append and truncate tasks with a range and generation. Only the matching
  successful completion changes the
  stable log tail; a completion from an old term may describe a durable disk
  write but may not acknowledge the previous leader or commit for its term.
  On the leader, the RPC adapter validates the request and decodes the reply.
  The Core adjusts the peer's probe and durable match, then indicates whether
  to retry, send a snapshot, check commit, or report failure.
  Commit requires a current-term quorum and local durability. Followers bound
  commit by the matched durable prefix. Apply and checkpoint each have their
  own completion: the Driver flushes object writes before persisting the Apply
  checkpoint and advancing the log trim watermark.
- **Client write.** `mutable_pg::process` delegates to `write_and_wait`, which
  validates and locks the object, encodes a business entry and submits it to
  the Driver. `raft_write_entry` consults Core admission and queues the entry;
  `raft_flush` executes the Core's batch plan and issues the local log write.
  The Core only opens a new normal batch once the previous tail is committed;
  a membership record is published separately. Once the Core commits,
  `take_apply_ready` supplies the next index.
  The Driver reads its entry, invokes the state machine, and completes the
  client request after successful Apply, not on send or log flush.
- **Membership.** The Core owns learner catch-up and the joint/final phases.
  It compares current and target voter IDs to select learners, independently of
  endpoint metadata and PG creation.
  Configuration entries use the same durable match and current-term commit
  path as ordinary entries. A new leader resumes the last configuration from
  its log and can finish a committed joint change; it cannot commit an older
  term's configuration directly. Even a leader excluded from the final quorum
  writes the final entry locally, steps down after commit, and requests a
  transfer to a caught-up voter. The Driver persists configuration metadata
  before writing the associated log batch, and on recovery discards tentative
  metadata that has no corresponding durable entry. Learner `EAGAIN` uses the
  existing heartbeat batch for retry and does not count as a durable match.
  The asynchronous create-PG callback holds a weak Driver reference and
  validates the leader term and learner identity before starting its probe.
  Dispatch iterates a stable list of learners so an immediate failure can
  cancel the change without invalidating the iteration. An overlapping voter
  in a joint configuration has one progress and lease record even after a
  cold load. It counts independently in both required quorums, but receives
  only one message from a broadcast. The configuration adapter updates the
  Core voter IDs and the Driver's endpoint/progress handles together, including
  after log truncation and startup recovery.
- **Recovery and lease reads.** Startup derives the committed prefix from the
  applied checkpoint and compacted boundary. A new leader uses a current-term
  no-op before serving lease reads, then checks quorum leases and applied
  progress. A local durable suffix can still be uncommitted. For a lagging
  peer, the Core chooses the recovery range and whether its durable MatchIndex
  permits completing recovery or notifying membership. The Driver reads the
  planned range or starts snapshot I/O, and rechecks the term and peer identity
  if a learner completion can change the configuration inline.
- **Snapshots.** The Core captures the sender's applied index, its log term,
  the leader term, the destination, and a transfer generation. Creation IO
  fences Apply and membership proposals until the Driver reports completion.
  Only a final acknowledgement from the matching peer, generation, and term
  advances durable peer progress. The Driver owns object iteration, read
  buffers, RPCs, and asynchronous cleanup. The receiver persists the receiving
  boundary before mutating objects. Once the full object state is flushed it records reset pending,
  resets and flushes the log, then marks installation complete. Startup can
  repeat a pending reset. A replica that had only received some batches asks
  for retransmission.
- **Stop.** The Driver stops admitting work, drains local I/O and queued
  AppendEntries, releases snapshot resources, and closes its log. RPC buffers
  remain owned by their transport completions. Repeated Stop callers receive
  the same result. RDMA client cleanup keeps the connection alive while
  removing its indexes, closes the QP before releasing buffers, and does not
  wait for a CQE that an unsignaled send will never produce. RDMA server close
  removes its CM/CQ indexes and drops work that was queued before the QP closed;
  dispatched RPCs retain their application buffers until the service returns.
  The TCP connector polls pending sockets without blocking the owner reactor
  on a dead peer. The per-Shard connection cache coalesces dials for one peer
  and endpoint and ignores completions superseded by an endpoint change or stop.

## Verification

```sh
cmake -S src/chunkserver/pg/mutable/raftgroup/core -B build/raft-core
cmake --build build/raft-core
ctest --test-dir build/raft-core --output-on-failure
```

The test also runs through `make unit`. It exercises a scripted three-node
partition and restart, and 128 fixed-seed schedules of reordered acknowledgements
for a five-node joint configuration. A separate test restarts a replica with a
partial snapshot, rejects the stale transfer acknowledgement, and resumes the
durable AppendEntries and Apply path at the restored snapshot boundary. These
Core tests use in-memory inputs.

WSL Docker evidence is grouped by binary, with `chunkserver.sha256` in each
run directory under `.cache/wsl-logstore-fwcpeNw4/` in the enclosing OmniStore
workspace. The independent Core tests also cover stale log completions,
protected committed prefixes, both majorities and local flush when resuming
a joint change, and a leader outside the final quorum.

| Build | Verified scenarios |
| --- | --- |
| `raft-log-contract-20261209/` | Standalone Core, full C++ build, 19 unit binaries, full TCP integration, TCP and WSL Soft-RoCE replacement and interrupted snapshot retransmission, TCP single-voter addition. Soft-RoCE logged close timeouts even with a two-second fixture deadline. |
| `raft-membership-resume-20261209/` | Full build, independent Debug Core, 19 unit binaries, full TCP integration, single-voter addition, TCP and Soft-RoCE replacement. TCP `remove-leader-tcp` verifies the new leader reads data after the old leader removes itself. In `failover-tcp-gdb`, the debugger kills the old leader after joint commit but before final append; the new leader completes the change, then the old leader restarts from its original disk. Both client reads pass. TCP snapshot retransmission passed in `snapshot-tcp-retry-balanced`; Soft-RoCE snapshot retry did not pass in this build (leader lost its majority lease during the offline-follower writes). |
| `raft-cq-default-20261209/` | Full build, independent Debug Core, 19 unit binaries, Soft-RoCE replacement, TCP addition, and interrupted snapshot retransmission over TCP and Soft-RoCE. TCP remove/recreate verified that the old replica's log blob was removed, the same PG was recreated, data read back, and all four OSDs exited cleanly. The joint-failover run reached the new configuration and read data after election, but the killed leader's fixture used `notice`, hiding the `info` load marker required by the test. The full TCP suite stopped at `TestDockerImmutableUnavailable` because its surviving primary timed out. |
| `raft-snapshot-contract-20261209/` | Full build, independent Debug Core, 19 unit binaries, full TCP integration, TCP and Soft-RoCE interrupted snapshot retransmission, TCP and Soft-RoCE membership scenarios, TCP joint-failover with old-leader disk restart and readback, and TCP remove/recreate and shutdown. The standalone test covers the creation fence, chunk versus final acknowledgement, stale generations and terms, and demotion. |
| `raft-reply-contract-20261209/` | Full build, independent Debug Core, 19 unit binaries, both snapshot retransmission runs, Soft-RoCE replacement, and TCP addition, joint-failover, and remove/recreate. The fixed-seed schedule now uses the production reply transition. The full TCP suite stopped at the intermittent surviving-primary timeout in `TestDockerImmutableUnavailable`. |
| `raft-learner-contract-20261209/` | Full build, independent Debug Core, 19 unit binaries, full TCP integration, both snapshot retransmission runs, Soft-RoCE replacement, and TCP addition and joint-failover. Two unreachable learners returned a nonzero error, left the configuration and readable data intact, and did not prevent a later successful addition. The remove/recreate script again selected an old leader with its required info markers disabled; this run does not count as a recreate pass. |
| `raft-joint-progress-20261209/` | Full build, independent Debug Core, 19 unit binaries, full TCP integration, failed-learner retry, TCP and Soft-RoCE interrupted snapshot retransmission, Soft-RoCE replacement, and TCP addition, joint-failover, and remove/recreate. In a separate TCP run, all four OSDs were killed after the joint commit but before the final append. All four reloaded the joint log index from disk, elected a new-term leader, finished the change, and read back the data. The two-shard, eight-PG run passed batched heartbeat routing and readback after OSD restart. The joint progress regression fails when linked with the previous `raftgroup` archive and passes with the current archive. The standalone binary's dynamic dependencies are the C/C++ runtime only. |

With the previous 16-entry default RDMA CQ, connection teardown logged CQ
errors and subsequent connection refusals in Soft-RoCE. The default is now
8192 entries and explicit configuration still overrides it. The retransmission
fixture still logged a shutdown deadline with an outstanding RPC after the
injected peer crash; this is not a clean-shutdown result for all RDMA paths.
The default TCP suite has passed on multiple candidates but intermittently
times out when probing an immutable primary after killing a replica. The TCP
connector already performs a blocking connect poll on the owner shard (the
fixture allows five seconds). During the campaign-candidate fault injection,
one-second `/proc` wait-channel samples found each surviving OSD's reactor
blocked in `poll_schedule_timeout` while SDK primary probes timed out. That
run recovered within the test window; it demonstrates reactor stalls but
does not attribute every failed probe to the same call. No test assertion or
production timeout was relaxed.

`raft-stop-finalization-20261209/` isolates the change that retains the Driver
list through shard stop dispatch and reclaims create-PG RPC contexts if dispatch
to the owner fails. The build, standalone Core, 19 C++ unit binaries, full TCP
integration, TCP snapshot and membership, failed-learner retry, Soft-RoCE
replacement, joint-config cold restart, and multi-PG batched heartbeat passed.
The first Soft-RoCE snapshot run stopped before the interrupted transfer when
the test client exhausted connection retries (exit 57); a rerun of the same
binary passed. This does not resolve the intermittent connection failure.

`raft-recovery-contract-20261209/` validates the recovery decision extraction:
full build, standalone Core, 19 C++ unit binaries, full TCP integration, both
interrupted snapshot retransmission cases, Soft-RoCE replacement, failed-learner
retry, TCP addition, joint failover, and remove/recreate. The TCP integration
detected transient unavailable-primary probes but passed without changing the
test thresholds.

`raft-membership-delta-20261209/` passed build, standalone Core, 19 C++ unit
binaries, both interrupted snapshot cases, and the targeted membership and
recreate scenarios. Its full TCP suite failed in `TestDockerImmutableUnavailable`
after the surviving primary failed to answer all 20 `unavailable-c` probes in
30 seconds. The failure is not counted as a full-suite pass.

`raft-campaign-contract-20261209/` validated the campaign extraction:
full build, independent Debug Core, 19 C++ unit binaries, full TCP integration,
TCP interrupted snapshot retransmission, TCP voter addition and joint failover,
joint-config cold restart, failed-learner retry, Soft-RoCE replacement, and
TCP remove/recreate. The eight-PG, two-shard batched heartbeat and restart
readback passed in `multi-pg-heartbeat-offline`; the first run hit a Go module
proxy timeout after the heartbeat check. The default Soft-RoCE snapshot runs
passed 1700 majority writes but failed to connect a new client for multi-object
writes (exit 57), before snapshot installation could be tested. Kernel logs
and the binary backtrace located the crash in RDMA server `post_recv`: a queued
CQE could repost a receive after its socket had destroyed the QP. Setting the
existing retry interval to 100 ms in `snapshot-rxe-paced-100ms` reduced the
leader's exhausted dials to the killed replica from 414/431 to 5 without fixing
the new client's CM rejections. This was a diagnostic configuration, not a
production default change or a snapshot pass. With a debugger attached to the
surviving leader, one timing-sensitive run passed; that was not a fix.

`raft-rdma-close-20261209/` validates unified RDMA server teardown: full build,
independent Debug Core, 19 C++ unit binaries, full TCP integration, TCP and
Soft-RoCE interrupted snapshot retransmission, Soft-RoCE replacement, failed
learner retry, TCP addition, joint failover, and remove/recreate. The RXE fixture
installed the retransmitted snapshot and read back both test objects.

`raft-follower-plan-20261209/` validates the standalone follower plan and all
targeted snapshot/membership fixtures. The TCP integration still failed at
`TestDockerImmutableUnavailable` on this pre-connector-fix candidate.
`raft-tcp-poller-20261209/` and `raft-voter-quorum-20261209/` passed full build,
the independent Core, 19 C++ unit binaries, the full TCP integration suite
(including the unavailable-replica test), and the targeted snapshot and
membership fixtures. The TCP unit test verifies delayed connect completion and
pending-dial cancellation before stop completion.

`raft-shard-poll-20261209/` is the current WSL acceptance build. Its saved
`chunkserver.sha256` was checked before the additional cluster runs. The same
build passed the independent Debug Core (C/C++ runtime dependencies only),
the full C++ build and 19 unit binaries, `make integration-omnistore` including
`TestDockerImmutableUnavailable`, and the following cluster checks:

| Check | Evidence directory |
| --- | --- |
| TCP snapshot interruption and retransmission | `snapshot-tcp-retry/` |
| Soft-RoCE interrupted snapshot, retransmission, and both object reads (three runs) | `snapshot-rxe-graceful/`, `snapshot-rxe-pass-2/`, `snapshot-rxe-pass-3/` |
| TCP voter addition and old-leader loss during joint consensus; Soft-RoCE replacement | `membership-add-tcp/`, `failover-tcp-gdb/`, `membership-rxe/` |
| Failed learners followed by a successful retry; same-ID PG removal and recreation | `membership-failed-learners/`, `recreate-tcp/` |
| Four-OSD cold restart from the persisted joint configuration and client readback | `cold-joint-restart/` |
| Two Shards, eight PGs: batch heartbeat routing, write and restart readback | `multi-pg-heartbeat-offline/` |

The two repeated RXE runs also sent `SIGTERM` after readback, checked each
surviving process's exit status, and found no new reactor segfaults. The
connection to the deliberately killed replica still hit the existing bounded
client teardown deadline before the final OSD stop; that is distinct from an
OSD shutdown hang. See `verify-shard.sh` in the run directory for the extra
checks. No TCP or RXE fixture threshold was relaxed.

Soft-RoCE does not establish physical RDMA behavior. The isolated TCP Compose
fixture uses the amd64 image, a non-conflicting subnet, and the cached SPDK
build's runtime libraries. A TCP fault-injection run is separate from an RDMA
fault-injection run and neither can substitute for the other.

At the Shard scheduler candidate, runtime C++ in `raftgroup/` is 9,068 lines
(including 1,162 lines in `raft_core.h` and `raft_core.cc`), versus 8,046 lines
at `ed49f1c3`. The standalone Core regression source adds 1,124 lines, excluded
from the runtime count. The refactor removes StateMachine-side Raft driving,
the per-PG Apply, proposal, and AppendEntries pollers, and separate Driver
quorum tallies.

Performance tuning is deferred. An earlier paired AIO benchmark against
`ed49f1c` showed a write regression with the stronger flush-before-ack
semantics; see `raft-perf-20261209.1FsHtB/paired-24k/report.txt`. This is
not a performance result for the membership-stage build.

The design reference is [etcd Raft v3.6.0](https://github.com/etcd-io/raft/tree/v3.6.0),
in particular RawNode's Ready and async storage completions, unstable log
acknowledgement, and the joint quorum. OmniStore uses separate typed decisions
and completion methods rather than a unified Ready/Advance queue. The Driver
translates between `raft_entry_t` and persisted/wire entries and assembles
outbound RPCs. It executes the Core's batch, durability, recovery, and membership
work rather than reconstructing the quorum or log-matching decisions. The
configuration adapter still owns endpoint metadata and compatibility with the
on-disk configuration history.
