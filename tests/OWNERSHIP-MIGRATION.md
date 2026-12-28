# Cross-repository test ownership audit

Baseline: OmniChunkStore `e677ec59`; JuiceFS `bd3b4a6b` on `omnistore-integration`. This is a migration checklist, not a test report.

| Class | Existing paths | Ownership and action |
| --- | --- | --- |
| A | `tests/unit.sh`, `tests/check-chunkserver-boundaries.py`, in-module C++ and Go tests | Keep in OmniChunkStore; run independently of any JuiceFS checkout. |
| A | `tests/integration/omnistore/{cluster,localstore,sdk}` and suite scripts | Keep native test cases; flatten the now-redundant `omnistore` directory and update CMake, SDK replacement paths, run wrappers and docs. |
| A | `tests/robustness/{mutable,immutable,fault,history,report,traffic}` | Keep models and fault coverage in OmniChunkStore. Preserve attached RDMA tests and existing user edits. |
| A | `tests/performance/immutable` and SDK benchmark | Keep native benchmarks and their workload; expose a native Make target. Existing RADOS scripts do not directly benchmark librados. |
| B | `tests/integration/juicefs/{run,execute,smoke,extended,physical-gc}.sh`, `.github/juicefs-nvme/juicefs-smoke.sh` | Move the FUSE, S3, GC and extended tests to JuiceFS alongside its upstream `integration/` tooling, without replacing upstream targets. |
| B | `tests/performance/{juicefs,rados}`, `tests/infrastructure/performance` | Move the entire JuiceFS benchmark chain, including Ceph/Redis provisioning, benchmark image, and client scripts; keep parameters unchanged. |
| B | `tests/infrastructure/integration`, `tests/infrastructure/common/compose/juicefs-runtime.yml` | Move JuiceFS-specific build context, FUSE privileges, metadata services and cache/data volumes into JuiceFS. |
| B | `deploy/docker/{compose/juicefs.yml,juicefs,images/juicefs-demo.Dockerfile}` | JuiceFS demo and checkout/build logic, separate from the storage runtime. Relocate ownership and remove the storage repository's need to pull JuiceFS. |
| B | JuiceFS `pkg/omnistore` and existing adapter tests under other packages | Keep in place; provide a targeted test entry and preserve baseline upstream workflows. Untracked packing tools and generated fixtures are not migration inputs. |
| C | `tests/lib`, common cluster Compose/config, `deploy/docker/compose/runtime.yml` and storage builder | OmniChunkStore owns cluster provisioning and diagnostics. Consumers supply their own Compose overlays, callback and results directory. |
| C | `.github/juicefs-nvme/{build,guest,juicefs-cluster}.sh` and `tests/integration/juicefs/run-nvme.sh` | Split storage build and packaging, QEMU host, VFIO/RXE setup and cluster lifecycle from the JuiceFS build, packages, AWS CLI and assertions. |
| D | Legacy JuiceFS job and rehomed scripts in OmniChunkStore | Remove only after their replacements have run. Keep pre-existing tests intact during verification. |

TCP integration overlays are resolved relative to the first Compose file, not the overlay's directory. Make the JuiceFS build context and source bind mount explicit; inside the build container the repositories must remain logical siblings for `go.mod`'s SDK replacement. Preserve test data volumes, Redis DB isolation and diagnostics paths. QEMU runs an isolated guest callback with `/lab/bin`, `/lab/lib` and the cluster's `/lab/pool-id`; only the JuiceFS caller supplies FUSE, Redis, AWS CLI and scenario assertions. Each CI checks out its own source; the JuiceFS workflow must explicitly select an OmniChunkStore revision without triggering OmniChunkStore CI recursively.

## Verification checkpoints

- Migrated JuiceFS TCP/`io_uring`: FUSE remount/read and Gateway restart, Range GET and deletion passed in `juicefs/tests/results/20261228-122532-912544/`; the JuiceFS executable was compiled from the working tree. The OmniChunkStore cluster reused the WSL build.
- Migrated JuiceFS Soft-RoCE/PCIe NVMe: both FUSE and Gateway passed through the new JuiceFS Make target and shared lab (`.cache/juicefs-migrated-nvme.BfEtev`), using the existing `48ad34ce` storage and `bd3b4a6b` JuiceFS payload. This verifies the launcher migration, not a fresh build of the final commit pair.
- Native Soft-RoCE/PCIe NVMe: the newly compiled SDK suite exercised Write Once, range reads and native write/page lease checks in `.cache/omni-native-migrated-nvme.OAaIe2`; the OSD/Monitor payload was reused. The active transport was RDMA, not TCP fallback.
- Native TCP capacity restart: all 252 acknowledged objects and the tombstone were checked after a real `ENOSPC` and OSD crash (`tests/results/20261228-122917-930562/`). The overall run stopped at the existing 8 GiB free-space gate after the test; it was not a full-suite pass.
- Protocol and ChunkServer module checks, the `omnistore_service` target and JuiceFS `pkg/omnistore/...` adapter unit tests passed independently. The Compose configurations for both migrated benchmarks and the demo resolved; their run-time coverage is still pending.

The copied extended wrapper has baseline references to the retired JuiceFS object adapter: two filtered tests no longer exist, and several present tests call `CreateStorage("omnistore", ...)`, which the current backend explicitly rejects in favor of native physical chunks. Do not count a regex with no matching tests, or switch the live scenario to another backend, as preserved coverage. Audit each scenario against the current native adapter and replace stale fixtures before accepting the extended suite.
