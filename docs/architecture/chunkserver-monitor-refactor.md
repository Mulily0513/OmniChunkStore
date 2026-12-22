# ChunkServer and Monitor refactor: validation record

Baseline: `75e340fd`. This record distinguishes functional evidence from
unverified cases and performance hypotheses.

## Ownership and call paths

```text
Before
  SDK and peers -> OSD endpoint -> shared PG route -> owner Shard -> PG
  OSD -> Monitor: discovery, map/config polling and Raft notifications

After
  SDK and peers -> owner Shard TCP/RDMA -> DataPlane -> local PGManager
    -> MutablePG / Raft or ImmutablePG -> LocalStore channel -> completion
  Monitor leader -> OSD management gRPC -> owner ControlPlane
    -> asynchronous lifecycle message -> owner Shard -> observation
  Monitor leader -> etcd: fenced desired state and confirmed observations
```

| Path | State owner | Responsibility |
| --- | --- | --- |
| `src/chunkserver/osd.cc` | SPDK application thread | Compose components and order startup, listener quiescence, PG drain, connection shutdown and storage teardown |
| `src/chunkserver/service/controlplane/` | OSD's management SPDK thread | Management RPCs, OSD identity and fence, desired revision, lifecycle coordination and paginated observed state |
| `src/chunkserver/service/dataplane/` and `src/chunkserver/pg/` | Each Shard's SPDK thread | Dispatch directly to the local PG, own its lifecycle and route its peer traffic to the destination Shard |
| `src/chunkserver/transport/` and `src/chunkserver/localstore/` | Connection / SPDK channel owner | Transfer buffers, perform I/O and deliver terminal completions; retain shared device resources under their existing owners |
| `src/monitor/cluster/` and `src/monitor/service/` | Current Monitor leadership term | Maintain versioned placement and liveness, probe and reconcile OSDs with bounded workers, and publish after fenced etcd writes |
| `sdk/go/internal/routing/` | SDK | Resolve placement and Shard endpoints; refresh stale routes instead of using OSD-side forwarding |

Administrators register the persisted OSD UUID and management endpoint first.
Monitor calls `GetInfo`, resolves the OSD ID and sends `Initialize`. After
`GetStatus` reports the current incarnation ready, Monitor sends
`ApplyDesiredState`. Acceptance is not completion. Monitor observes local PG
progress, Raft leadership and committed membership separately. Only a matching
committed configuration can finalize pending membership in the persisted PG map.
Existing I/O uses the already installed configuration while Monitor is absent;
this is not a promise that new placement or administrative changes remain available.
ControlPlane schedules lifecycle work but does not reach into private Mutable
or Immutable implementations. Peer endpoint refresh and membership changes
enter the owner Shard's PGManager with the expected generation; it applies the
mode-specific behavior and completes the management request.

At shutdown the application closes management admission and starts the Shard
listener drains before requesting PG stop. Listener drains and PG stop must
overlap: a Raft proposal without quorum may retain its RPC closure until the
PG cancels it. A socket deadline alone cannot release a service closure. The
application waits for listeners, ControlPlane and PG stop to finish before
stopping outgoing connections and tearing down storage. An unacknowledged
proposal is not guaranteed absent after recovery.

Removed: the outbound OSD Monitor client, heartbeat-by-map-polling, old OSD
push notifications, native OSD management / leader lookup RPCs, and the
OSD-wide PG dispatch table and hot-path cross-Shard forwarding. The Shard
separation does not itself establish throughput, latency or CPU improvements.
For detailed contracts see [ChunkServer modules](chunkserver-module-contracts.md)
and [Monitor](monitor.md).

## Evidence

Logs below are WSL lab directories under the repository's sibling `.cache/`;
each row identifies the scope of the corresponding run, not a claim that all
scenarios ran on the same artifact or transport.

| Run | Verified behavior | WSL evidence |
| --- | --- | --- |
| Full unit suite | Protocol regeneration check, ChunkServer dependency boundaries, 23 C++ unit executables, Go CLI, Monitor and SDK suites | `pull-control-final-unit.H7LZdZ/run-boundaries-fixed.log` |
| TCP + io_uring; two Shards | Wrong-Shard rejection, restart readback, 2→3 membership restart and confirmation, Immutable API | `member-retry.zUULJs/run.log` |
| TCP + io_uring stale Shard placement | The dual-Shard launcher first verifies actual wrong-Shard rejection. A Monitor relay then exchanges the two Shard endpoints only in the first map it returns to each SDK client. With retries disabled the read fails without data; allowing one retry fetches exactly one fresh map and succeeds for both read and write. Readback validates the original bytes and the newly written suffix | `live-stale-shard.iMj6ej/run.log`, `sdk/go/stale_route_integration_test.go` |
| Final TCP + io_uring dual-Shard launcher | After narrowing the PG boundary, revalidated 2→3 membership across Monitor/OSD restart, persistent data, Immutable API, wrong-Shard rejection and management-only partition recovery | `member-boundaries-final.qPxt29/run.log` |
| TCP + io_uring membership commit before Monitor confirmation | A lab gRPC relay withheld the actual Shard 1 committed membership proof (index 4) from Monitor while passing other RPCs. Monitor retained the pending 2→3 placement across SIGKILL and restart. Once the relay stopped withholding the proof, Monitor confirmed index 4, published all three members, and SDK readback matched bytes written before the expansion | `membership-commit-before-ack.N21ypn/run.log` and `omnistore-node.KavqBZ/{withheld-proof.log,membership-committed-but-unconfirmed.json,membership-after-monitor-crash.json,membership-map.json}` in that lab |
| Live management partition | Third OSD Down/In while readback works, same process rejoins and applies newer configuration | `management-partition.VTUDwe/run.log` |
| Single stalled reactor | Real Shard 1 pause, Shard 0 continues reporting progress, same process resumes Ready | `stalled-reactor.PpvOX7/run.log` |
| Monitor HA | Pause and network disconnection in separate runs, successor write, reconnect and durable write with recovered quorum | `pull-control-ha-final.CIVWJN/{pause,isolate}.log` |
| TCP + io_uring snapshot | Three Mutable replicas, one follower killed, writes with a majority, successful snapshot install after restart and byte-verified reads from the leader | `shard-snapshot-recovery.BrbA55/run.log` |
| Soft-RoCE + io_uring snapshot | After one Mutable follower was killed, 1,700 writes completed with a majority. The restarted follower installed index 1720, and the leader returned matching bytes for two objects | `shard-rdma-snapshot.peFqTn/run.log` |
| Soft-RoCE + io_uring snapshot interruption and failover | Killed the recovering follower after a successful non-final chunk and before final-chunk completion. It restarted and installed snapshot index 1720. After an acknowledged write with the third replica paused, killed the original leader and resumed the third replica. The recovered replica became leader in a newer term; direct RDMA reads from its advertised endpoint matched two pre-snapshot objects and the post-snapshot write | `shard-rdma-recovered-leader.yuwYx0/run.log`, `before-pg.json`, `after-pg.json`, `after-osd.json` in the same lab |
| TCP + io_uring shutdown with an outstanding proposal | Both followers paused; leader's successful local log append counter advanced without a write ACK. Before the fix the leader did not exit within the 15-second test bound. After the fix it exited cleanly in under one second, the client received `PG_SHUTDOWN`, and a previously acknowledged object matched byte-for-byte after restart | `shutdown-pending.PmAKlB/run.log` and `shutdown-pending.TfP6sQ/run.log` |
| TCP + io_uring deletion with an outstanding proposal | Same quorum loss and local-append check, followed by Monitor pool deletion. The write returned `PG_SHUTDOWN`, the former Shard endpoint returned `PG_NOT_FOUND`, and the OSD stayed running | `delete-pending.u3t8Zg/run.log` |
| Final TCP and Soft-RoCE shutdown with an outstanding proposal | Both transports returned `PG_SHUTDOWN` for the locally appended write, then the leader exited cleanly. After restart a previously acknowledged object passed byte comparison on both transports | `shutdown-final-tcp.2jJ7MU/run.log`, `shutdown-final-rdma.5U2Oso/run.log` |
| JuiceFS FUSE / Gateway, TCP + io_uring | Immutable 3/3; separate namespaces; remount / restart readback | `pull-control-juicefs-tcp.evM8gM/run.log` |
| JuiceFS FUSE / Gateway, Soft-RoCE + simulated NVMe | Immutable 3/3, QEMU controllers bound to VFIO, both real client paths passed | `pull-control-juicefs-nvme.wQgnDg/guest-results.log` |

In the 4 GiB PG creation lab, the fourth PG could not allocate its 1 GiB
Raft log and rejected a write. After deleting the sacrificial pool, the
original desired PG became active without resubmission, accepted a write,
and the existing PG passed byte verification. The first direct read after
OSD restart failed to connect; restart readback remains unverified
(`pg-create-enospc-retry.Dy63Yt/run.log` and `survivor-restart-read.log`).
Deletion under a storage I/O fault also remains unverified.

The TCP snapshot run confirms installation
and readback through the original leader, not interruption or recovered-leader
readback; both were verified separately over Soft-RoCE. The shutdown and deletion lab `run.sh`
drivers can be replayed in fresh lab directories; never reuse their disks or
point the destructive tests at a running cluster.

## Performance comparison procedure

Use separate Release builds of the baseline and the candidate, pin the
toolchain and dependencies, and provision fresh test directories with the same
replica counts, Shard/core assignments, CPU placement and persistence settings.
Alternate baseline and candidate runs on the same host; do not test both at once.
For an Immutable end-to-end cross-check use `make performance SUITE=jfs-omni` on each
build with the same pinned JuiceFS workload and configuration. For data-plane
comparison, drive the same seeded Mutable and Immutable workloads at matched
sizes, concurrency and read/write mix, and retain raw latency samples rather
than averaging percentiles. Report operations/s, bytes/s, P50/P99/P999, and
failed or timed-out operations separately.

On a Linux host with PMU and kernel tracing support, collect cycles and
context switches for the same OSD worker scope, and normalize by successful
operations. Count Shard messages at the dispatch boundary and measure lock
wait on the same workload. Measure fio or equivalent device headroom separately
without serving clients from the baseline device concurrently. WSL and the
QEMU guest can prove functional behavior and produce environment-specific
timings, but Soft-RoCE and emulated NVMe cannot establish physical NIC or SSD
performance.

An initial WSL comparison (`controlplane-compare-retry.wirK8P`) alternated
Release builds in fresh TCP/io_uring clusters: three OSDs, two Shards per OSD,
eight PGs per pool, 4 KiB, eight client workers, 8,192 timed operations and
two SDK retries permitted on both variants. The repeated Mutable read-only
samples are 20,220–24,812 IOPS (79.0–96.9 MiB/s) on the baseline versus
2,275–2,313 IOPS (8.9–9.0 MiB/s) on the candidate. The baseline read
P50/P99/P999 ranges are 0.255–0.258 / 2.040–2.397 / 2.712–4.335 ms; the
candidate ranges are 3.794–3.805 / 6.357–6.521 / 12.028–12.854 ms. This was a
regression signal, not an isolated component measurement: the runs did not
hold leader placement fixed. Both variants failed the mixed Mutable
run on retryable routing/leader errors that exhausted the configured retries;
neither reached Immutable in that batch. Retain the failed samples and do not
infer a broader throughput, CPU or lock-contention result from the read-only data.

The separate read-only runs in the same lab reached both modes. Mutable was
25,751 → 2,433 IOPS and Immutable was 24,317 → 2,036 IOPS. The Mutable read
`backend_io` mean was 173 → 788 µs and `rpc_dispatch` was 2.2 → 4.5 µs
(8,256 successes each, including 64 untimed seed reads). These counters
include Reactor scheduling delay in asynchronous I/O and do not establish
that device service time regressed. PG lookup and locking remained below the
reported microsecond precision; the measured stages do not explain the entire
end-to-end gap.

Changing the management gRPC completion-queue probe from `system_clock::now()`
to an explicitly expired monotonic deadline removed the read-only regression
in two same-setting candidate runs (`candidate-cq-expired*` in the same lab).
The owner Reactor must sample the queue without waiting for gRPC's deadline
handling. Candidate Mutable read throughput returned to 24,302–24,539 IOPS
(94.9–95.9 MiB/s), with P50/P99/P999 of 0.247–0.252 / 2.101–2.107 /
2.865–3.243 ms. Immutable read throughput returned to 26,122–28,148 IOPS
(102.0–110.0 MiB/s), with P50/P99/P999 of 0.239–0.252 / 1.385–1.898 /
2.152–2.593 ms. The matching baseline Immutable runs measured 24,317 and
27,678 IOPS. The baseline Mutable read-only repeat had a 231 ms P999 outlier
and measured 5,083 IOPS, so these data show recovery to the baseline's normal
range, not a statistically established speedup.

At 50% writes, the 16 GiB images hit SPDK `ENOSPC` because new 4 KiB objects
reserve 4 MiB blobs. After the failed run, two candidate OSDs also failed to
finish graceful shutdown and the disposable container was killed. A bounded
rerun with the current binary and the same three-OSD, dual-Shard, 16 GiB setup
logged allocation `ENOSPC` in all three OSDs and all processes exited within
20 seconds of SIGTERM, without SIGKILL (`shutdown-multipg-enospc.d3wipf/run.log`
and `candidate-16g/osd-*/osd.log` in that lab). This rerun did not collect
individual exit codes or verify restart readback; Mutable had already
stopped on a routing/leadership error and Immutable failed during its mixed
workload. The earlier shutdown stall was not reproduced, not ruled out.
The 64 GiB rerun passed the Immutable workload on
both builds (227 and 287 IOPS), but the baseline round initially overlapped
with teardown of the failed lab, so do not use that pair to claim a speedup.
Mutable exhausted its routing/leadership retries on both 64 GiB runs. Compare
using non-overlapping rounds before accepting the mixed-load results. Hardware
performance and CPU/lock/message counts remain unverified.
