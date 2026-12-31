# Native test redesign audit

## Robustness closeout (`e001d76e`)

The frozen-tree acceptance ran in WSL2 (`6.18.54.1-microsoft-rdma-WSL2`,
x86_64), using Docker TCP + SPDK io_uring and a QEMU/KVM guest with Soft-RoCE
and emulated PCIe NVMe. All matrices used seed `1` and source fingerprint
`138a92d225b1efcf3c29c46d3dd1d751c0e345251ae5517905f699fb0a29e184`.
The result root on WSL is `/mnt/c/Users/10958/omni-robustness-final-e001d76e/`.
These are local results, not hosted CI or physical RDMA/NVMe results.

| Execution | Result | Evidence (relative to result root) |
| --- | --- | --- |
| TCP Smoke | 2/2 PASS | `robustness-matrix.Lyj1pQ/matrix.json` |
| RDMA Smoke | 2/2 PASS | `robustness-matrix.VpFb3E/matrix.json` |
| TCP Full | 16/16 PASS | `robustness-matrix.uY81Gj/matrix.json` |
| RDMA Full | 14/14 PASS; 2 hardware-deferred | `robustness-matrix.9PKrCU/matrix.json` |
| RDMA Hardware | 2 BLOCKED; no passes | `robustness-matrix.RZlbBB/matrix.json` |
| TCP Hardware (invalid selection) | Rejected, driver exit 2 | `hardware-verify/tcp-uring.log` |

RDMA Hardware requires independent peer isolation and proof of an actual data-path
partition for both pools. The current fixture returns driver exit 1 (Make exit 2)
instead of treating co-located RXE as isolated. The deferred cases are not passes.

Independent Immutable Delete attempts completed within each verified required-replica
outage (TCP: 2–6 in each of four workload cases; RDMA: 2–6 in each of three).
There were no forbidden Delete ACKs. The cases verified idempotent retries and
directly checked each replica, including rejection of late writes after deletion.
Negative policy tests cover missing, insufficient and overlapping samples, false
ACKs, and missing recovery evidence.

Unit and Protocol Check passed (`unit.log`). The io_uring LocalStore fixture
checked exact size and bytes for empty, partial, unaligned and full 4 MiB
snapshots on install and after same-device reopen. The metadata decoder rejects
a missing `logical_size` with `EPROTO` for existing objects; an explicit zero is
valid. Mixed-version snapshot exchange and rolling upgrades are not supported.
The decoder test was rerun with assertions enabled (`snapshot-size-assertions.log`);
the test target now retains those assertions in Release builds.

Robustness and SDK Go race tests and Robustness vet passed (`final-race-vet.log`).
Default SDK vet still reports four pre-existing unkeyed `Endpoint` literals in
routing tests; rerunning with just the composites analyzer disabled passed.

## Robustness follow-up (`f527452d` baseline)

The previous push passed Smoke on both backends. The scheduled Full at
[`b8cdd7fa`](https://github.com/Mulily0513/OmniChunkStore/actions/runs/52429728974)
passed TCP Robustness but failed RDMA Robustness: in the disk-corruption case,
`TestLiveImmutableCorruptReplica` reported `healthy OSD 3: no compatible data endpoint`
after a successful rejoin probe. This remains a failure, not evidence of data loss or repair.

The follow-up rejects malformed/empty histories and separates a mutation's
commit outcome from its error category. The fixed-size Mutable model rejects
concurrent ownership and does not accept definitely rejected writes as data.
Three independent datasets now separate pre-fault data from active writes and
fresh post-recovery I/O. The window report accounts for overlapping requests
separately and asserts Immutable 3/3 write safety and baseline read availability
when the fixture proves those membership/policy assumptions. The Mutable workload
now has a seeded byte-level range oracle and a bounded concurrent case that
checks legal orders subject to real-time precedence. Immutable has direct
per-replica checks; ordinary SDK fallback alone cannot satisfy those checks.

### Open findings from TCP process-kill

- **Data correctness:** run `20261229-121439-3468273` wrote and verified
  65,536 bytes for `robustness/active-000-000001`, but recovered `Stat`
  returned 4,194,304 bytes. Snapshot installation transferred a fixed 4 MiB
  image without the logical length. The sender now includes the logical
  length, and the receiver preserves it on disk even if the padded bytes
  match. Isolated io_uring with a close/reopen verified the exact length and
  contents; the final live snapshot/rejoin regression is separate evidence.
- **Availability:** the same run recorded `ErrUnknownOutcome: EOF` in the
  concurrent case. The WSL kernel recorded a `reactor_2` segmentation fault
  on the same timestamp. Queued lock grants are now removed before calling
  their completion, with a regression for synchronous release on rejection.
- **Replica verification:** the Mutable workload now prepares deterministic
  expectations from actual workload histories and requires independent
  LocalStore inspection of the three stopped test OSDs. The inspector rejected
  wrong size and digest in an isolated io_uring test. Manifest race tests
  reject inconsistent datasets and ambiguous baseline expectations. Full
  three-OSD evidence must come from the real TCP and RDMA workload cases.
- **Diagnostics:** a mixed-tree RDMA run completed Mutable process-kill,
  but the UART archive transfer stalled for minutes and logged guest RCU
  warnings before eventually completing. An independent guest successfully
  transferred and verified a 4 MiB archive via virtio-serial. This is not a
  full RDMA rerun and does not establish that the kernel stalls are fixed.

### Frozen-tree acceptance on WSL

The acceptance batch used `f527452d` with source fingerprint
`108c511edfecdf4b707374280a58df9990641103627d5be9bcf8767b13e5c9aa` and seed `1`.
Each profile and backend was invoked as `make robustness PROFILE=<profile>
BACKEND=<backend> SEED=1`. These are local WSL results, not GitHub Actions results.

| Backend and profile | Result | Evidence in the run's results directory |
| --- | --- | --- |
| TCP + io_uring Smoke | 2/2 PASS | `robustness-matrix.XP4GOY/matrix.json` |
| Soft-RoCE + emulated NVMe Smoke | 2/2 PASS | `robustness-matrix.G5t7cI/matrix.json` |
| TCP + io_uring Full | 16/16 PASS | `robustness-matrix.Qkst7U/matrix.json` records 14 passes; `NODE_LAUNCHER_TEST_PASS`, `CONFIG_MONITOR_REJOIN_PASS`, and command exit 0 cover the two controls outside that version's matrix |

TCP capacity validation observed real ENOSPC, verified exit 137 for all three
OSDs, and checked all 252 acknowledged chunks and a tombstone after reopening
their original volumes. In TCP Immutable network isolation the target's
advertised data endpoints were unreachable; 55 protected reads succeeded and
none of 11 fully contained Put operations returned success. For disk corruption,
`WORKLOAD_REPLICA_VERIFIER_REJECTED_CORRUPTION_AFTER_SDK_FALLBACK` proves the
same per-replica verifier detected a bad replica even when ordinary SDK reads
returned the correct bytes. Restoring the original byte is not automatic repair.
The source used by the acceptance batch predates the report and Recovery checks;
the two must not be reported as the same run.

### Readiness and report follow-up on WSL

The follow-up used the same base commit and seed, with source fingerprint
`552e56945851495b6d48f1986c01f1e6df2d45f2f8906da59b884d3f326ba36f`.
The WSL artifact root for this batch is
`/mnt/c/Users/10958/omni-robustness-audit.0cQPXW/readiness-acceptance.zKsgOf/`.
These are local results, not GitHub Actions or physical RDMA/NVMe results.

| Execution | Result | Matrix directory |
| --- | --- | --- |
| TCP + io_uring Smoke | 2 PASS | `robustness-matrix.2YuinJ` |
| Soft-RoCE + emulated NVMe Smoke | 2 PASS | `robustness-matrix.16MuZr` |
| TCP + io_uring Full | 15 PASS, 1 FAIL | `robustness-matrix.Aw16Ha` |
| Soft-RoCE + emulated NVMe Full | 12 PASS, 2 FAIL, 2 BLOCKED | `robustness-matrix.k1eR7C` |
| Soft-RoCE + emulated NVMe Immutable pause, two targeted replays | Both PASS | `robustness-matrix.IjtPGP`, `robustness-matrix.1v8hzg` |

The TCP Full failure was the Launcher fixture's stale Shard refresh: the
read and write returned `NotLeader` within the original retry budget.
Monitor failover and rejoin passed. In the two Immutable RDMA pause replays,
`/proc` confirmed the target stopped, the protected history reads passed 31/31
and 42/42, and neither window acknowledged any of its four Put calls. There
was no fully contained Delete sample in either pause window; independent
recovery writes, reads, deletes and per-replica validation passed.

In RDMA Full, all three capacity-test OSDs reported SPDK `-ENOSPC`.
After three process kills and reopening the original NVMe images, the
fixture checked the bytes of all 252 acknowledged chunks and the tombstone.
The corruption fixture verified correct SDK fallback and independently
rejected the damaged replica before restoring the changed byte in the test
image. This is not automatic repair. Both RDMA network-isolation cases
were BLOCKED: the co-located RXE fixture did not demonstrate a partition.

The Ubuntu 6.8.0-155 QEMU guest in `rxe-netns-trace.xsajse` registered
an RXE device in the root namespace even when created from a child with
exclusive RDMA namespace mode. `rxe-netns-move.umaq6l` returned
`Operation not supported` when explicitly moving the device. Neither
probe reached RDMA traffic. An independent guest per RDMA peer or another
supported topology must demonstrate target path loss, survivor reachability
and target path restoration with the target OSD still running.

The targeted replays in `serial-diagnostics-resume.giJS4I` passed the
TCP Launcher stale-Shard case (`robustness-matrix.JCkgXy`) and Mutable RDMA
pause and process kill (`robustness-matrix.rrqpeF`, `robustness-matrix.yRjufm`).
The two RDMA replays used source fingerprint
`2e4b86f21efe9a1c6011f97dbbc743fe48435f32a32fb19aa8eed2161cc024af`.
The pause replay recorded 69 successful Active writes and 69 successful
Active reads wholly inside the fault window. These targeted results do not
replace the failed Full results or establish the cause of either intermittent
failure.

`go-protocol-unit.log`, `robustness-race-vet.log`, `static-validation.log` and
`model-policy-negative-controls.log` record the Go, Protocol, shell and model
checks. Negative controls reject unavailable fault windows, unsafe ACKs, missing
fault evidence, late recovery, missing protected data, rejected-write data,
resurrection, corrupt/short reads and malformed histories. The case reporter
also rejects missing execution evidence and distinguishes required Skip,
unsupported environment, setup failure and injection failure.

### RDMA Mutable pause availability failure

In `readiness-acceptance.zKsgOf`, `robustness-rdma-nvme-mutable-pause-resume.UKkTlo`
confirmed that OSD 1 entered process state `T`. In the 10.029 s verified
fault window, the original leaders of PGs 1.1 and 1.0 lost their majority
leases after 4.498 s and 9.154 s. After the existing 6 s election grace,
seven writes were rejected and one was unknown; no Active read or write
succeeded wholly within that interval. One protected read succeeded. New
leadership was logged only after the fault window. See `pause-election-correlation.log`
beside `rdma-nvme-workload-mutable.pz47Sq/guest-artifacts` and its machine-readable
`workload-results/fault-traffic.json`. This is a failed availability assertion,
not proof of data loss. The process-kill timeout in the same batch occurred
during guest dependency installation, before fault injection, and is unrelated.

The paired comparison `mutable-rdma-pause-paired.HOkA0x` shows that the
older passing run stopped a leader of one PG. The failed follow-up stopped
a follower of both PGs; both surviving leaders subsequently lost leases.
The two source fingerprints and placements differ, so the pass does not
invalidate the failure. The transport cause is not yet established.

### Recovery deadline negative control

The new report distinguishes cluster readiness from recovery of data I/O.
The deadline covers both a successful read of a protected object and a new
Active write/Put, started after cluster readiness and completed before the
recovery deadline. The independent Recovery dataset still checks fresh
write, read and delete after this workload.

The isolated `recovery-policy-selfcheck.Lzu6ey/validation.log` records policy
unit tests, race and vet. A late read, late write, failed read and a read
that started before cluster readiness were all rejected in negative tests.
Offline replay of eight TCP workload histories and five Immutable RDMA
workload histories preserved all passes; the failed Mutable RDMA pause
still failed the in-fault availability assertion. These are report replays,
not fresh cluster runs with the strengthened validator.

### Recovery-gated matrix and process-stop follow-up

The WSL batch `recovery-gated-acceptance.S53OWV` ran at fingerprint
`e553c1ea512017a77512b70abad370fd59c9fab573762542e7018edb94f85cc1`.
Both Smoke runs passed 2/2. TCP Full (`robustness-matrix.EWwP8h`) had 15 PASS
and 1 FAIL: Immutable process-stop had no Put fully contained in its
fault window. The baseline reads and post-fault replica checks passed,
but neither proves write safety during the window. The cleanup audit
found no remaining containers, networks or volumes for the 13 logged
temporary Compose projects.

RDMA Full (`robustness-matrix.rIqgCv`) had 13 PASS, 1 FAIL and 2 BLOCKED.
Mutable pause again failed in-fault availability after election grace.
In `rdma-nvme-workload-mutable.9NKVo0`, the paused OSD was initially leader
for both PGs. A surviving OSD became leader for both, then lost the PG 1.1
lease while the other live voter's heartbeat was suppressed. This confirms
the symptom, not the cause of the pending append or missed renewal.
Recovery checks passed after resume. The shared namespace capability probe
(`rxe-netns-shared.frP419`) exposed devices but did not complete even the
pre-fault target RDMA exchange; neither network-isolation case passed.

The process-stop fixture now waits for the existing minimum mutation
sample count before restarting; absent samples still fail and release the
fault. Targeted reruns in `process-fault-sampling.btbqT3` passed on both
backends at fingerprint
`62b7d2464ab61e9cda04f8511c0d24fbbe4562b5d89337cbdf7ea752575e7a20`.
TCP recorded 4 in-window Put attempts and 16 successful baseline reads;
RDMA recorded 12 in-window Put attempts and 20 successful baseline reads.
Neither backend acknowledged any Put in that window. These two replays
do not turn either earlier Full result into a pass.

### RDMA mutation outcome on request deadline

At fingerprint `103e3da69d58c5df78fd25c4374f750632cf1d0de6fc7258a70a8260ab4c2bfc`,
TCP Full recorded 16/16 PASS in `post-docker-recovery-tcp-full.6h2Nao`.
Mutable RDMA pause passed the availability window but failed history validation
in `post-docker-recovery-rdma-pause.WMA5gv`. The bytes of rejected `w-0-602`
explain the exact digest of `r-0-839`; the successful `w-0-839` does not cover
the entire read. See `rdma-byte-range-forensics.w8K2Am`.

The RDMA Go adapter now preserves native outcomes and returns an unknown
outcome when a deadline or cancellation wins after native handoff. Otherwise,
the retry loop could replay an uncertain mutation and return a later definitive
rejection. Before native handoff cancellation still proves no submission;
explicit server rejections retain their existing semantics. The history oracle
was not changed. At fingerprint
`8621c48f9be79216a977f5dcd257c1ee8c8cb95669a6d54e704f0d470f2f7301`, the tagged
SDK regression and the seed-1 Mutable pause replay in `rdma-handoff-fix.vqQOJg`
passed, including recovery and direct replica validation. The replay recorded
one write deadline as unknown and 14 other unknown writes. This does not prove
the intermittent leader-lease availability failure is resolved.

`control-build-negative.2Vc3Rx` uses a nonexistent Docker socket. Launcher and
Monitor prebuild failures each produce a planned case record with a link to
the shared build log; the TCP smoke setup failure also records infrastructure
failure. None of the three is counted as PASS or BLOCKED.

### RDMA transport/recovery fixes and single-fingerprint acceptance

Subsequent root-cause fixes resolved the crashes and exhaustion paths exposed by
repeated `rdma-nvme/mutable/pause-resume` runs:

- `transport/rdma/memory_pool.h`, `transport_data.h`, `client.h`: capped
  per-connection in-flight RDMA payload blocks (`test_rdma_memory_pool`).
- `transport/rdma/client.h`: cleaned stale busy-list/priority-busy-list entries,
  guarded reentrant `shutdown_now()`, and fixed missing `break;`/`default:` in
  `set_failed_msg()` (`test_rdma_client_busy_list`).
- `raft_server.cc`: added diagnostic logging on majority-lease `step_down`.
- `raft_node.h`, `raft_server.cc`, `spdk_buffer.cc`, `rolling_blob.h`,
  `disk_log.h`, `raft_log.cc`, `kv_store.h`: deduplicated `do_recovery`
  in-flight reads (`_recovery_read_in_flight`) and added buffer exhaustion and
  alignment guards (`test_buffer_pool`, `test_log_buffer_exhaustion`,
  `test_pg_boundary`).

In `/mnt/c/Users/10958/omni-robustness-audit.0cQPXW/fix2-coredump-verify/`,
three consecutive `rdma-nvme/mutable/pause-resume` runs (`SEED=1`, `90s`) passed
(`driver.exit=0`, `recovery_ms` = `128`, `119`, `5220`) with zero core dumps,
zero `SIGSEGV`, zero `disk_log::read` errors, and zero `step_down` entries.

All four matrices below ran on WSL at `HEAD=f527452d808b7eaef9401b2fd8f53d02dfbc64ea`,
`SEED=1`, and identical source fingerprint
`59163eb9a0274a545b1142a9e1d5b9476ea8b03351136f863c436843798ba2c1`
(before this post-acceptance edit to `tests/TEST-AUDIT.md`). Artifact root:
`/mnt/c/Users/10958/omni-robustness-audit.0cQPXW/final-acceptance-fix2/`.
These are local WSL results, not GitHub Actions or physical RDMA/NVMe results.

| Execution | Result | Matrix directory |
| --- | --- | --- |
| TCP + io_uring Smoke | 2 PASS | `tcp-smoke-rerun/robustness-matrix.1Jo8Q6` |
| Soft-RoCE + emulated NVMe Smoke | 2 PASS | `rdma-smoke/robustness-matrix.PoR9b4` |
| TCP + io_uring Full | 16 PASS | `tcp-full/robustness-matrix.8UzS12` |
| Soft-RoCE + emulated NVMe Full | 14 PASS, 2 BLOCKED | `rdma-full/robustness-matrix.jPwRbp` |

The initial `tcp-smoke` invocation in `final-acceptance-fix2/tcp-smoke/`
exited `129` (`SIGHUP`) during `configure-noout` of `tcp-uring/mutable/replica-smoke`
before any OSD started (`immutable/replica-smoke` passed in the same batch).
Both `tcp-full`'s `mutable/replica-smoke` and the detached `tcp-smoke-rerun`
(`setsid -f`, same source fingerprint) passed cleanly.

Across all 14 workload cases in `tcp-full` and `rdma-full`:

- All 7 Mutable workloads passed `concurrent-validate.log` and per-OSD
  `MUTABLE_REPLICA_CONVERGENCE_PASS`, served 27–57 successful baseline reads
  and 439–2,258 Active reads / 439–2,255 Active writes wholly inside the fault
  window, and passed fresh Recovery write/read/delete validation.
- All 7 Immutable workloads served 20–54 successful baseline reads during the
  fault window, attempted 1–14 in-window Puts with zero false acknowledgments
  (all `unknown`), reported zero mismatches, and passed fresh Recovery
  put/read/delete validation.
- `tcp-full` recorded `PASS` for `capacity`, `disk-corruption`,
  `localstore-recovery`, `node-launcher`, and `monitor-failover`.
- `rdma-full` recorded `PASS` for `rdma-lifecycle`, `majority-loss`,
  `write-interrupt`, `shared-read-slot-fallback`, `capacity`, and
  `disk-corruption`. Only `rdma-nvme/{mutable,immutable}/network-isolate`
  recorded `BLOCKED` (exit `78`: co-located RXE cannot be isolated by TCP/UDP
  filters).
- Zero core dumps, zero `SIGSEGV`, zero `disk_log::read` errors, and zero
  `step_down` entries appeared across `rdma-smoke`, `tcp-full`, and `rdma-full`.
  (The single `ENOMEM` string in `tcp-full` is the expected
  `localstore-recovery` log confirming clean `ENOMEM` exit under forced iobuf
  exhaustion.)

Full `make -C tests unit`, `go test -race -count=1 ./...` and `go vet ./...`
in `tests/robustness`, `bash -n` across `tests/**/*.sh`, and `git diff --check`
passed. `shellcheck` is not installed in the WSL environment. Negative controls
remain preserved under `/mnt/c/Users/10958/omni-robustness-audit.0cQPXW/`
(`matrix-negative-controls.lGFV7r`, `mutable-real-history-negative.A6jX5l`,
`immutable-real-history-negative.PEH3n2`, `report-infra-negative-control.x20Uot`,
`control-build-negative.2Vc3Rx`, and `recovery-policy-selfcheck.Lzu6ey`).

## Original redesign baseline

Baseline: `ebd5cc41`, matching GitHub `main` at the start of the redesign.
This records observed coverage and gaps, not a claim that the new matrix passes.

| Baseline fixture | Contract and current ownership | Baseline execution and gaps |
| --- | --- | --- |
| Root `Makefile`, `tests/Makefile`, `tests/unit.sh` | Protocol, module boundaries, C++ module tests, Go CLI/Monitor/SDK unit tests | The TCP CI job ran the full unit list. Runtime memory, TCP framing, RDMA memory pool, Raft core and local persistence checks are module tests, not end-to-end evidence for either backend. Keep the unit entry unchanged. |
| `sdk/go/*_test.go`, `src/monitor/**/*_test.go`, `src/chunkserver/tests/` | SDK request semantics, Monitor config and placement, transport, PG and LocalStore internals | Some live fixtures are guarded by environment variables and are not exercised by ordinary Go unit runs. Inventory the selected live tests independently of `go test ./...`. |
| `tests/integration/sdk/go/sdk_e2e_test.go` | Mutable native I/O, unaligned overwrite, readback, stat and delete | TCP CI selected it indirectly through `OMNISTORE_GO_SDK_E2E`; RDMA did not select it. Uses pool 1. |
| `tests/integration/sdk/go/native_e2e_test.go` | Immutable Write Once, empty and maximum chunk, range/read leases, concurrent writes, deletion | Both CI jobs selected the test; only RDMA set `OMNISTORE_E2E_REQUIRE_SPLIT=1` for native write and page leases. Restart phase belongs to a fault scenario. An SDK read does not prove all replicas match. |
| `tests/integration/sdk/go/immutable_{e2e,capacity}_test.go` | Required replica loss, safe failure, real ENOSPC, durable ACKs and tombstone after crash | TCP CI ran these through the integration entry. Move lifecycle to Robustness, retain existing assertions and same-volume recovery. The current fixtures can be selected by exact name rather than relying on successful skips. |
| `tests/integration/localstore/{smoke,startup}.sh` and `tests/CMakeLists.txt` | SPDK file-backed basic operations and LocalStore executables | `smoke.sh` is a normal fixture. `startup.sh` mixes SPDK iobuf failure, optional OCF memory failure, LogStore crash/trim fault and Immutable placement migration recovery. Move fault lifecycle to Robustness. |
| `tests/integration/cluster/` | Node Launcher, duplicate device/core rejection, config revisions, management inventory, snapshot stress | Launcher has both healthy restart and forced faults behind optional flags; standalone Monitor failover and stalled-reactor helpers are also present. Split healthy and fault entry points without losing optional branches. Not all ran in baseline CI. |
| `tests/robustness/{mutable,immutable,traffic,history,report,fault}/` | Pool-specific workload/models and validation, JSONL history, Compose process/network/storage scenarios | Manual, TCP only. The readiness check proves a success before fault but not traffic while the fault is effective. Mutable workers use separate object IDs. Restart/storage modes currently cover process lifecycle, not device errors. |
| `tests/robustness/fault/rdma-commit-ack-drop.patch` | Reproducible RDMA ACK-loss fixture recipe | Not connected to CI or normal build. Keep its intent and assertions when replacing it with an explicit test-only hook. |
| `deploy/docker/compose/runtime.yml`, `tests/lib/`, `tests/infrastructure/common/` | Compose runtime, testing overlay, sequential OSD registration, health polling, cleanup and diagnostics | Native TCP uses file-backed SPDK io_uring with a checked seccomp profile. Do not infer data backend from a Monitor RPC response. |
| `tests/infrastructure/rdma-nvme/` | QEMU/KVM, RXE, VFIO and PCIe NVMe guest; native test or downstream callback | Baseline guest provisions one Monitor and one 3/3 Immutable pool. It checks RXE/VFIO and RDMA listener startup, not every per-case data path or restart. Retain existing downstream defaults. |
| `tests/performance/immutable/` and SDK performance fixture | Native Immutable benchmark and attached-client mode | Outside this redesign. Keep CLI, sample sizes, dependencies and assertions unchanged. |
| `.github/workflows/ci.yml` | Build/units/TCP native integration; guest immutable SDK integration | No Robustness jobs, full/smoke matrix, or scheduled run. The TCP integration command did not select standalone Node Launcher or LocalStore smoke. |

## Layout and runner ownership

The top-level directories are unchanged. The principal changes are to the
fixtures they own and the runner that selects them:

| Before (`ebd5cc41`) | Current runner and ownership |
| --- | --- |
| `integration/{cluster,localstore,sdk}` contained healthy and fault lifecycle scripts | Same folders retain healthy entry points and shared test executables; `robustness/{fault,immutable}` owns Monitor failover, stalled reactors, crash/reopen and capacity lifecycles. |
| `integration/run-nvme.sh` selected a guest SDK test | Removed; `infrastructure/rdma-nvme/run-native.sh` builds and boots the guest for either Integration or Robustness on either pool. Guest and Compose adapters call the same pool scenario scripts. |
| `robustness/{mutable,immutable}` held separate model, traffic and verification logic | Same pool directories own the model and scenario; shared execution, JSONL history, fault helpers and reports remain in `robustness/`. `run-matrix.sh` selects backend, pool and profile. |
| `lib/` provided Compose cluster lifecycle and diagnostics | Adds `run-case.sh` for common result metadata and keeps Compose-specific readiness in the Compose runner; guest lifecycle stays outside `lib/`. |
| `performance/immutable/` and the attached SDK performance test | No diff; not selected by hosted checks. |

See [test commands and dependencies](README.md#make-入口). The full commit list
can be obtained with `git log --reverse --oneline ebd5cc41..HEAD`.

## Classification changes

- Healthy TCP SDK execution selects the two explicit test names, forces TCP,
  binds the current run's results directory and verifies both tests actually passed.
- The required-replica/crash reference scenario provisions a dedicated Immutable
  pool under `robustness/immutable/required-replica-scenario.sh` (TCP and RDMA).
- `integration/sdk/go/capacity.sh` moves to `robustness/immutable/capacity.sh`;
  `integration/localstore/startup.sh` moves to `robustness/fault/localstore-recovery.sh`.
  The Go and C++ scenario bodies stay where their modules share helpers.
- Monitor config failover and the stalled-reactor fixture move from
  `integration/cluster/` to `robustness/fault/`; the Node Launcher selects
  healthy and fault cases explicitly. QEMU host and guest lifecycle live together
  in `infrastructure/rdma-nvme/` rather than under Integration.

## Coverage and evidence

| Scenario | TCP + io_uring path | Soft-RoCE + emulated NVMe path |
| --- | --- | --- |
| Healthy Mutable SDK I/O and concurrent overwrite | SDK passed (0.08 s as the post-recovery probe) | SDK passed (0.38 s), including disjoint and overlapping writers with an independent final-state oracle |
| Healthy Immutable Write Once / size / lease / intent / reclaim | SDK passed (0.13 s); independent target verification passed (0.02 s) | SDK passed (1.56 s); independent target verification passed (0.12 s) |
| Mutable Leader SIGKILL and restart | Smoke passed (97.97 s end-to-end), including new leader/term and new I/O after recovery | Passed: different leader and higher term, committed bytes during outage and after restart, then new I/O |
| Mutable majority loss and follower promotion | Passed (126 s): isolated follower cannot acknowledge a write. The original leader rejoins on its same volume, but the surviving follower must win a higher term and serve the bytes acknowledged while the old leader was offline. | Passed (147 s) with the same scenario and assertions on Soft-RoCE and emulated NVMe. |
| Healthy two-Shard lifecycle | Node Launcher: two OSDs and two PGs pass clean close/reopen; the actual leader serves exact bytes, and wrong-Shard reads and writes are rejected at both OSDs. | Guest: three OSDs, two Shards each, and two PGs on distinct Shards. Clean exit and reopen on the same disks preserve all six RDMA endpoints. Mutable re-reads both probe chunks (116 s); Immutable verifies payload and tombstone independently on all three targets before and after reopen (119 s). Wrong-Shard rejection is not exercised on RDMA. |
| Immutable required replica unavailable and all-OSD restart | Smoke passed, including independent reads of all three replicas and tombstone checks before/after recovery | Passed: missing required replica rejects new Put success; all three independent replicas verify 4 MiB payload and tombstone before/after same-disk restart |
| Partial Immutable Delete during an OSD outage | Passed: Delete rejects success, both surviving replicas tombstone the chunk, and restart preserves those tombstones while the third replica retains the original bytes until retry | Passed with the same phase checks: idempotent retry makes the chunk absent on each of the three targets independently |
| Concurrent traffic through process fault | Compose process kill/stop/restart and network disconnect | Process kill passed: 23,044 Mutable / 1,478 Immutable validated operations; zero mismatches, acknowledged writes before and after outage |
| OSD pause and resume under load | Mutable: 27,419 validated operations, 868 started while paused, no mismatches | Immutable: 1,620 validated operations, 4 started while paused, no mismatches |
| RDMA request/lease lifecycle | Not applicable | Deadline/resume (0.36 s), Close while paused (2.83 s), and prepared payload cancellation (2.13 s) passed |
| Native write-slot exhaustion and reclamation | Not applicable | WSL guest `rdma-lifecycle` passed (99 s total; cancellation case 0.15 s). The canceled request's slot remains unavailable while the peer is paused; after resume the same DMA address is reusable, repeated close of the old lease cannot release the new lease, retained bytes stay intact, the same client serves RPCs, and pool counters return to baseline. |
| RDMA QP recovery after peer exit | Not applicable | WSL guest run passed (117 s): confirmed OSD SIGKILL, a connection failure on the warm client, and same-disk reopen on the same endpoint. The fixture matched reciprocal QPs to client/OSD threads and asserted QP 39 changed to 210 in the same client process. Baseline bytes and new SDK I/O passed. |
| Interrupted Immutable write with two durable replicas | Not applicable | Deterministic barrier test passed (16.52 s): kill paused third OSD, require unknown outcome with no ref, restart same disk, retry with new ID, reclaim abandoned attempt |
| SDK SIGKILL during an Immutable 3/3 write | Not run | After two replicas return the original bytes and the required third OSD is stopped, the writer is killed (exit 137). A new SDK process reads the persisted intent, verifies the same bytes on both surviving replicas, writes under a fresh ID, fences the abandoned attempt and validates the retry on all three replicas (verifier: 0.90 s). |
| Immutable 3/3 durable response discarded at the SDK transport boundary | Not run | Passed (0.32 s): Unknown Outcome without a reference, fresh-ID retry, direct read of the replica whose reply was discarded, fenced reclaim |
| Immutable 3/3 durable ACK suppressed before RDMA SEND | Not run | Opt-in patched server in isolated Soft-RoCE/NVMe guest passed (10.36 s); both server marker records exactly matched the SDK's independently read-back ChunkID/OSD pairs. Normal builds do not include the hook. |
| ENOSPC after durable writes | Real `ENOSPC` recorded by the OSD; all 252 acknowledged chunks and a tombstone survived same-volume crash/restart | Real `ENOSPC` recorded on all three emulated PCIe NVMe disks. The same SDK fixture verified all 252 acknowledged chunks and a tombstone after crashing all OSDs and restarting without mkfs (fill: 11.22 s; recovery verifier: 3.70 s). Strict RDMA probes require every target of both PGs to serve before each phase. |
| LocalStore failure and reopen | Passed on real io_uring with two reactors; optional OCF branch not run | No equivalent guest fixture yet |
| Single Immutable replica corruption and failover | Passed (140 s): one persisted payload byte changed while OSD 3 was stopped; its direct read rejected the checksum, the other two matched, and SDK recorded one initial and one failover attempt with correct data. All three matched after restoring the byte. | Passed with the same checks on an emulated PCIe NVMe namespace; the guest temporarily bound only the test OSD's controller to Linux NVMe while offline, then returned it to VFIO before starting SPDK. |
| Monitor config leader crash and rejoin | Passed on three Monitors: confirmed SIGKILL (exit 137), successor preserved committed state, and the original container restarted on the same volume and participated in quorum after the successor stopped | No equivalent guest fixture yet |

Results above are from individual WSL runs, not a single green final matrix.
The RDMA path validates Soft-RoCE, VFIO and SPDK against virtual PCIe NVMe, not
physical hardware performance. After the first TCP run stopped at the unchanged
8 GiB guard, a historical lab disk was archived and tests ran on real Compose
clusters. The TCP `all` entry subsequently ran both SDK suites; the standalone
launcher and LocalStore cases stopped during a build with incompatible cached
Abseil headers and libraries. The initial TCP Mutable smoke used 30–60 s Raft
elections with a 30 s observation window; the fixture now uses the same default
Raft timers as the guest, without changing the assertion or deadline.
The TCP Node Launcher subsequently passed with source-equivalent test binaries
and real io_uring. A clean offline build using the pinned dependency sources
passed all 23 C++ unit cases, Go units, Protocol Check and the LocalStore smoke
and recovery fixtures. For hosted status, see the
[successful five-job push run at `14111bb0`](https://github.com/Mulily0513/OmniChunkStore/actions/runs/52249929904).
That run selected Robustness `smoke`, not the full Nightly matrix. The newer
client-exit, partial-delete and NVMe capacity checks were not in that run.
The [manual Full run at `14111bb0`](https://github.com/Mulily0513/OmniChunkStore/actions/runs/52249978769)
passed Unit, both Integration jobs and RDMA Robustness. TCP Robustness failed:
both process-stop cases checked for exit before graceful shutdown had finished,
and the capacity script could not inspect the OSD evidence because `rg` was not
installed on the runner. TCP process-stop now waits for and records the real exit
status, and capacity uses `grep -E` with the same ENOSPC evidence requirement.
The [push at `f7da0163`](https://github.com/Mulily0513/OmniChunkStore/actions/runs/52259427761)
also passed all five checks, including Protocol Check. Its fault profile was
`smoke`; that is not evidence that hosted Full or scheduled Nightly passed.

The Immutable oracle checks Placement and each target OSD independently through
replica RPC, not SDK fallback. Mutable smoke checks Raft leader/term and client
data across recovery. Mutable `majority-loss` additionally overwrites known data
with only two live replicas, then reads that version before the second leader
restarts. This proves the surviving follower has the acknowledged state in a
real election, but does not inspect every replica or prove arbitrary concurrent
overwrite histories. Workload tests validate history
and explicitly require traffic during the observed outage. The phase view omits
payload bytes; raw history remains available to replay the validator.

Remaining coverage includes delete/repair races, guest device I/O errors beyond
ENOSPC and persisted payload corruption, and server-side DMA pool/QP capacity
exhaustion (distinct from the verified Native client write-slot pressure). A guest OUTPUT
UDP/4791 filter did not block the co-located Soft-RoCE path; peer exit is verified,
but independent RDMA network partition is not.
Restoring the original byte is not evidence of automatic repair. Server-side ACK suppression for 3/3 writes was validated
locally with an isolated patched binary; default CI uses the SDK-side injection.
The existing isolated RDMA fault fixtures are not counted as hosted CI passes.
