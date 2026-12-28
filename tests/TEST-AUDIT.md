# Native test redesign audit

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
