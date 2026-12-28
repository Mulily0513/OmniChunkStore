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

## Replacement paths

| Before | Now |
| --- | --- |
| Omni `tests/integration/omnistore/` | Omni `tests/integration/{cluster,localstore,sdk}/` plus `run.sh` and `execute.sh` |
| Omni `tests/integration/juicefs/` and JuiceFS integration Docker/Redis overlays | JuiceFS `integration/omnistore/{run,execute,smoke,extended,physical-gc}.sh`, `Dockerfile` and Compose overlays |
| Omni `.github/juicefs-nvme/` and the old NVMe launcher | Omni `tests/infrastructure/rdma-nvme/` owns the lab and its `run-native.sh` entry; JuiceFS `integration/omnistore/run-nvme.sh` owns downstream scenarios |
| Omni `tests/performance/juicefs/` and `tests/performance/rados/` | JuiceFS `tests/performance/omnistore/`, including Ceph, Redis, the client image and FUSE/S3 workloads |
| Omni `make juicefs` and `deploy/docker/juicefs/` | JuiceFS `make omnistore.demo` and `integration/omnistore/demo/`, using Omni's base runtime Compose |
| Omni CI fetching JuiceFS | Omni `.github/workflows/ci.yml` builds and tests native storage; JuiceFS `.github/workflows/omnistore.yml` checks out the selected Omni revision |

The RADOS launcher still uses Omni's common Compose lifecycle and diagnostics; it
does not build or start Omni's Monitor or OSD. The JuiceFS build's SDK module
replacement still requires the Omni SDK at its sibling path inside the builder.

## Test scope and backend selection

The backend pair describes the data plane; the control plane remains TCP/gRPC. Suite selection and backend selection are separate concerns. There is no repository-wide backend switch.

| Scope | TCP + SPDK `io_uring` | Soft-RoCE + SPDK PCIe NVMe |
| --- | --- | --- |
| Unit and Protocol Check | Not a full-stack configuration; tests use their module's fixtures | Not a full-stack configuration; transport units do not imply NVMe coverage |
| OmniChunkStore native integration | `make integration SUITE=omnistore` (SDK and capacity/startup scenarios); separate Node Launcher and LocalStore suites | `make integration SUITE=rdma-nvme` (native Write Once, range reads and DMA leases) |
| JuiceFS FUSE/Gateway integration | `make test.omnistore.integration JUICEFS_BACKEND=tcp-uring` in JuiceFS | Same target with `JUICEFS_BACKEND=rdma-nvme` |
| OmniChunkStore robustness | `make robustness` runs the Mutable and Immutable suites on the standard Compose cluster | The full robustness suites are not wired to the QEMU lab; individual RDMA fault tests are not equivalent |
| Performance | The standalone native Immutable launcher creates a TCP/`io_uring` cluster; JuiceFS benchmarks have their own deployment and workload | An attached benchmark needs a separately prepared compatible cluster and an RDMA-capable client. This is not an automatic second run of each benchmark; the RADOS workload does not use an OmniChunkStore backend |

The RDMA/NVMe lab uses software RoCE and QEMU PCIe NVMe devices; results verify functionality, not physical RDMA or NVMe performance.

## Verification checkpoints

- Migrated JuiceFS TCP/`io_uring`: FUSE remount/read and Gateway restart, Range GET and deletion passed in `juicefs/tests/results/20261228-122532-912544/`; the JuiceFS executable was compiled from the working tree. The OmniChunkStore cluster reused the WSL build.
- Migrated JuiceFS Soft-RoCE/PCIe NVMe: both FUSE and Gateway passed through the new JuiceFS Make target and shared lab (`.cache/juicefs-migrated-nvme.BfEtev`), using the existing `48ad34ce` storage and `bd3b4a6b` JuiceFS payload. This verifies the launcher migration, not a fresh build of the final commit pair.
- Expanded JuiceFS FUSE/Gateway and physical GC checks passed on both backends: `juicefs/tests/results/20261228-123726-964037/` (TCP) and the run recorded by `.cache/juicefs-migration-physical-nvme.path` (RDMA). The RDMA run reused the same prebuilt payload as the launcher verification.
- Native Soft-RoCE/PCIe NVMe: the newly compiled SDK suite exercised Write Once, range reads and native write/page lease checks in `.cache/omni-native-migrated-nvme.OAaIe2`; the OSD/Monitor payload was reused. The active transport was RDMA, not TCP fallback.
- Native TCP integration passed after flattening (`.cache/omnistore-migration-native-tcp-final.log`): SDK, actual `ENOSPC` and crash/restart with all 252 acknowledged objects and the tombstone verified, two-reactor startup, and LocalStore recovery. This run reused WSL storage binaries; the earlier run at `tests/results/20261228-122917-930562/` stopped at the 8 GiB free-space gate.
- The standalone Node Launcher script passed with the existing WSL binaries and shared dependency caches. Its live Monitor inventory, configuration changes, restart and SDK persistence tests ran after flattening.
- An isolated Omni archive at `b0b14295` built from fresh dependency/build volumes without any JuiceFS checkout. Protocol Check, module boundaries, all 23 C++ test executables and all Go unit modules passed. The network retry reused a pinned Prometheus source checkout, not installed libraries. See `unit-retry.log` in the directory recorded by `.cache/omnistore-migration-clean.path`.
- The standalone SPDK LocalStore integration smoke passed with this freshly compiled build (`.cache/omnistore-migration-localstore.log`). JuiceFS `pkg/omnistore/...` adapter tests also passed independently.
- The migrated demo image built; the Compose runtime started the 3-OSD pool and mounted JuiceFS. FUSE write/readback/delete passed (`.cache/juicefs-migration-demo-run-final.log`). The runtime smoke used the existing storage binaries; the separate storage build is recorded above.
- JuiceFS + RADOS passed FUSE `bench` and Gateway `objbench`, with one thread, 8 MiB large files/objects and five small files/objects (`juicefs/tests/results/20261228-130358-1084556/`). An isolated tmpfs overlay for the three Ceph Monitor data directories avoided the near-full WSL filesystem; the BlueStore OSD data volumes were unchanged, and no Ceph safety threshold or benchmark default was changed. This smoke run is not a performance comparison.
- Native `make performance` passed the Immutable matrix smoke with concurrency 1, two operations per case and a 4 MiB dataset (`.cache/omnistore-migration-native-perf.log`). This validates the entry point, not throughput or latency; the workload defaults are unchanged.
- JuiceFS `make benchmark.omnistore` passed both FUSE `bench` and Gateway `objbench` with one thread, 8 MiB large files/objects and five small files/objects (`.cache/juicefs-migration-omni-smoke.log`). The production workload defaults remain unchanged.
- With the robustness module's SDK dependency checksums restored, the default `process-kill` and same-volume restart passed on the TCP cluster for Mutable (20,256 operations validated) and Immutable (1,466). See `.cache/omnistore-migration-robustness-{mutable,immutable}-fixed.log`. This does not cover the optional fault modes or the RDMA lab.
- JuiceFS extended TCP passed physical-block range/cache/filesystem/Gateway/compaction cases and the existing command integration with S3, WebDAV and FUSE ioctl checks (`juicefs/tests/results/20261228-130124-1068824/`). Generic object-format writeback, compression and encryption regression cases also passed separately. Native storage does not use that object adapter: the tests check unsupported options are rejected and exercise physical cache warmup in place of the obsolete object read-ahead fixture.

## Retirement status

OmniChunkStore's default Make and CI integration paths no longer call JuiceFS. The old TCP integration scripts/images and RDMA guest scenarios were removed after verifying the JuiceFS FUSE, Gateway, physical GC and extended replacements. Both old JuiceFS benchmark chains were removed after the migrated OmniStore and RADOS scenarios passed smoke tests. Native Compose no longer declares JuiceFS caches; the JuiceFS caller supplies those volumes.

The new workflows have not run on GitHub. JuiceFS's OmniChunkStore pin currently requires the corresponding local storage commit to be published before hosted checkout can reproduce it.
The nearly full WSL filesystem leaves the final pair's fresh QEMU run outstanding;
the software RDMA/NVMe validations above used the recorded prebuilt storage/client payloads.
