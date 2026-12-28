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

## Classification changes

- Healthy TCP SDK execution selects the two explicit test names, forces TCP,
  binds the current run's results directory and verifies both tests actually passed.
- The required-replica/crash reference scenario provisions a dedicated Immutable
  pool under `robustness/immutable/required-replica.sh`.
- `integration/sdk/go/capacity.sh` moves to `robustness/immutable/capacity.sh`;
  `integration/localstore/startup.sh` moves to `robustness/fault/localstore-recovery.sh`.
  The Go and C++ scenario bodies stay where their modules share helpers.
- Both pool modes on both backends, strict post-fault and per-replica oracles,
  remaining cluster fault classification, and CI matrix verification are subsequent
  acceptance gates. Do not treat the baseline RDMA Write Once pass as full coverage.
