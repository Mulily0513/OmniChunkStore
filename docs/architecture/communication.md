# Communication Architecture V1

```text
Go SDK / ChunkServer control plane --> Monitor gRPC/TCP --> placement / etcd
Go SDK routing --> typed DataRPC --> Go TCP -----------------------> Shard service
                              \----> CGO --> Native worker --\      /
PG / Raft --> Connect Cache --> SPDK thread ------------------+--> shared C++ RDMA RPC
```

The Monitor publishes topology, not a transport decision. One service set
per Shard is registered with each enabled listener. Socket and QP ownership
stays in `transport/tcp/` and `transport/rdma/`; `transport/rpc/` owns the
shared client, server and cache. `transport/endpoint.h` describes an address;
`transport/policy.h` defines the outbound transport policy. The existing
Monitor client submits cluster business operations over gRPC/TCP.

- Control path: ChunkServer binds its listeners, sends Boot to the Monitor,
  and consumes versioned OSD/PG maps. The Monitor persists advertised
  endpoints in its existing metadata store. The SDK reads those maps over
  gRPC; Monitor-to-Monitor coordination remains etcd-native.
- Data path: SDK routing selects the target Shard and passes its typed
  endpoints to `DataRPC`, which selects the backend. The listener dispatches to the
  owning Shard's service and PG. Replication gets a channel from Connect
  Cache on the owning Shard; it does not operate on sockets or QPs.
- Layout: shared endpoint and policy live at the `transport/` root;
  channel, controller, framing adapter, payload and cache live in
  `transport/rpc/`. Backend implementations live under `transport/tcp/`
  and `transport/rdma/`; Monitor and data business logic stay under
  `service/controlplane/` and `service/dataplane/`.

```text
src/chunkserver/
  transport/{endpoint.h,policy.h,rpc/,tcp/,rdma/}
  transport/rdma/{native_client.h,native_client.cc}
  service/{controlplane/,dataplane/}
sdk/go/
  client.go
  internal/routing/
  internal/transport/{data_rpc.go,datatcp/,datardma/,monitorgrpc/}
tests/integration/omnistore/sdk/go/
```

## Immutable RDMA payloads

Both RDMA CM peers must agree on `OMNIDMA` v1. A split frame describes a
single external Protobuf field by address, key and length, with separately
serialized metadata. The requester holds an advertised write source until
the reply or QP destruction; the responder holds an advertised read source
until release or QP destruction. The reader sends release only after RDMA
READ completion. Neither TCP nor the legacy RDMA frame changes, and no change
is required to Monitor routing, LocalStore or the disk format.

See [DMA memory](dma-memory.md) for copy counts, MR coverage, backpressure,
`NativeWriteLeaseClient`, ownership transfer with `TransferableReadLease`,
and validation boundaries for both RDMA and TCP.

## Deployment and compatibility

```json
{
  "transport": "rdma",
  "communication": {
    "listen": ["tcp", "rdma"],
    "replication": { "rpc": "omni", "transport": "auto" }
  },
  "tcp_bind_address": "192.0.2.10",
  "tcp_advertise_address": "storage.example.net",
  "msg_server_bind_address": "192.0.2.20",
  "rdma_advertise_address": "192.0.2.20"
}
```

RDMA also requires the existing RDMA device settings. Without a
`communication` override, `transport` retains the previous single-backend
behavior. Boot and map messages carry enabled listeners in `ShardCore.endpoints`;
`transport_mode` remains an alias when `transport` is absent.
The old address and port still describe the legacy listener. An old peer's
untyped address is interpreted using the connecting OSD's legacy `transport`
setting; it does not supply enough information for automatic negotiation.
The Go SDK retains both typed endpoints and interprets old maps as TCP only.
An untyped leader reply never overrides typed Monitor topology. Both discovery
and data methods use the same endpoint policy.

Automatic replication prefers a supported RDMA endpoint and can try TCP only
after a failed connection attempt. No published or issued RPC is replayed by
this fallback. Connection replacement retires the old channel; a superseded
attempt cannot install its result in the cache. Explicit removal unpublishes
the channel before asynchronous backend teardown, so lookups cannot reuse a
channel that is being closed.

Each local Shard owns its cache and tracks remote OSD and remote Shard
separately. Existing PG placement still routes to the matching Shard index.
The cache can resolve a route through policy or pin it to TCP or RDMA. A
physical dial is identified by the remote Shard, transport, address and
port; policy and pinned requests for the same endpoint join that dial and
can reuse its channel. Changing one endpoint retires only connections that
no longer match the route; retiring a shared channel removes all aliases
before closing it. RPC failure handlers retire only the channel that
carried the failed request, not a replacement published in the meantime.

## Payload and completion

`rpc_controller::attach_payload` accepts an optional owned, immutable byte
range for each direction. The attachment identifies one singular Protobuf
`bytes` field. The transport encodes that field with its existing tag and
length; there is no new wire-format version. Distinct controllers may retain
the same backing storage. TCP frames retain it through send or drop. RDMA
staging retains the transport-owned DMA storage until completion permits
reclamation; application callbacks do not revoke peer access to RDMA memory.
The Immutable PG read path attaches its buffer through this interface.

Transport failures are not proof that the service rejected a request.
A failure during validation or admission before enqueue leaves the request
unsent; a transport error or timeout after submission must be treated as
unknown unless the caller has stronger evidence. A received business reply
reports service rejection or success under that operation's existing storage
contract. The C++ controller classifies known admission failures as
`not_sent` and other transport failures conservatively as `unknown`.
The classification does not authorize retries. Callbacks run on the
owning Shard for asynchronous I/O; immediate admission failure may invoke
the callback inline. Transport completion and DMA reclamation are separate
from business completion.

`sdk/go/internal/routing/` resolves placement, while `internal/transport/`
selects among compatible typed endpoints. The default (`""` or `tcp`) only
creates `datatcp`. `rdma` requires `datardma` and never falls back. `auto`
prefers RDMA, uses TCP if the optional backend is unavailable, and tries TCP
after a definite RDMA connection failure before submission. A timeout or
unknown outcome never authorizes transport-level replay.

`transport/rdma/native_client.{h,cc}` wraps the same RDMA engine as the OSD.
One worker per handle owns polling, connection reuse and protocol callbacks.
It uses registered heap storage instead of the OSD shard DMA allocator and
does not initialize the SPDK environment, reactor or storage. The library
still links SPDK components used by the shared core, including its logging
and the OSD execution path. ChunkServer retains its SPDK thread and pollers.

The C ABI provides `omni_rdma_create`, `omni_rdma_call`, `omni_rdma_stop`,
`omni_rdma_close` and `omni_rdma_free`. Calls can run concurrently; callers
stop admission and join their calls before destroying the handle. Input is
borrowed only for parsing during the call. Output belongs to the caller until
released with `omni_rdma_free`. Go copies it before decoding; no RNIC access
targets Go memory. Context cancellation ends the Go wait, not the device
operation. The Native request retains its messages until transport completion
or safe shutdown. Business response codes remain in the protobuf response.

Future Heavyweight Client replication can use the typed topology and place
its replica selection, quorum and retry policy above the data RPC backend.
That policy is intentionally absent from V1. Copy reduction, shared DMA
buffers and batching can be evaluated separately without changing the
existing payload field encoding or replication contract.

## Verification Status

### Go RDMA SDK

The default SDK still builds with `CGO_ENABLED=0 go test ./...` from `sdk/go`.
For Linux RDMA, configure the existing ChunkServer CMake build with its
dependencies and build the optional shared library target:

```sh
cmake --build build --target omnistore_rdma_native
native_dir="$PWD/build/src/chunkserver/transport/rdma"
export CGO_ENABLED=1
export CGO_LDFLAGS="-L$native_dir"
export LD_LIBRARY_PATH="$native_dir${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd sdk/go && go test -tags omnistore_rdma ./...)
(cd ../juicefs && go build -tags omnistore_rdma -o juicefs-rdma .)
```

At runtime provide the shared library and its dependent libraries, an active
verbs device, RDMA CM access and enough locked memory for MR registration.
For JuiceFS using the OmniStore object backend, set
`OMNISTORE_SDK_DATA_TRANSPORT=rdma` to require RDMA, or `auto` to allow TCP.
Without the setting, JuiceFS continues to use TCP.

The SDK integration tests can be built with `-tags integration,omnistore_rdma`
from `tests/integration/omnistore/sdk/go`. Against a test cluster with Mutable
pool 1 and Immutable pool 2, set `OMNISTORE_GO_SDK_E2E=1`,
`OMNISTORE_E2E_MONITORS` to the Monitor address and
`OMNISTORE_E2E_DATA_TRANSPORT=rdma` to disallow TCP fallback. The WSL runs
`go-rdma-e2e.uADv4E` and `go-rdma-dual-restart.nSGG8a` passed the Mutable and
Immutable SDK tests with three Soft-RoCE/AIO OSDs. The latter also passed a
forced TCP run against dual listeners and verified Immutable data, ranges and
tombstones after all three OSD processes were killed and restarted on the same
disks. These runs precede the later Native dial coalescing and stop changes;
they do not validate those changes.

`go-rdma-dual-restart-current.USm9Om` rebuilt the integration test with
`go test -buildvcs=false -tags integration,omnistore_rdma -c` and repeated
the dual-listener run on the final Native and ChunkServer binaries with
the SDK deadline fix. Forced RDMA Mutable and Immutable operations and
forced TCP Mutable operations passed. After all three OSDs were killed
and restarted on the same disks, the forced-RDMA Immutable restart test
passed its data, range and tombstone assertions.

`go-rdma-auto-matrix.m85SN6` used that same SDK integration binary with
`OMNISTORE_E2E_DATA_TRANSPORT=auto` on three separate cluster layouts:
three RDMA-only OSDs, two dual-listener OSDs plus one TCP-only OSD, and
three TCP-only OSDs without an RDMA device in the test container. Both
storage modes passed in all three layouts. The saved Monitor JSON maps
record the actual endpoint types for each run.

After dial coalescing and stop changes, `go-rdma-mixed.hZp6rw` verified a
Monitor map with two dual-listener OSDs and one TCP-only OSD, then passed
the Mutable and Immutable SDK integration tests in `auto` mode.
`go-rdma-juicefs-default.IzBPoE` passed the JuiceFS object-backend live tests
with `OMNISTORE_SDK_DATA_TRANSPORT=rdma` against RDMA-only OSDs. It covered
small, empty and maximum-sized objects, 16 concurrent readers without retry,
and pre-cancelled object operations. The 5 MiB experiment
`go-rdma-juicefs.XhsRfD` did not pass the concurrent-read test; the passing
run used the default 128 MiB OSD payload budget with unchanged assertions.
`go-rdma-juicefs-current.VYMajl` rebuilt those object tests from JuiceFS
`893c8803` and the current SDK (including the deadline fix) using
`go test -buildvcs=false -tags omnistore_rdma -c ./pkg/object`. It reran
the same forced-RDMA tests with the final Native and ChunkServer binaries.
The object contract, concurrent reads and cancellation tests all passed.
The C++ build and all 22 executables listed by `tests/Makefile`'s `unit`
target passed; the build log is `comm-go-rdma-cpp.K5jFjs/final-unit.log`.
After the final Native initialization cleanup, the same 22 targets were
rebuilt with `cmake --build /out -j 4 --target $test_targets` and rerun
directly from `/out/src/chunkserver/tests`. All passed again in
`comm-go-rdma-cpp.K5jFjs/current-all-unit.log`.
`go-rdma-no-device.5g6Mof` verified that a tagged SDK without a verbs device
can perform both storage modes in `auto` against TCP-only OSDs, but forced
`rdma` fails at initialization. `go-rdma-close.6LDoHP` paused a connected
RDMA peer, verified Go cancellation and drained pending calls on close.
`go-rdma-reconnect.Dx6c7D` recovered a call using the same Native handle
and endpoint after an OSD kill and restart. `go-rdma-juicefs-tcp.krp0yQ`
passed the full TCP `make integration-juicefs` suite and cleaned up its
temporary Compose project.

`go-rdma-juicefs-tcp-current.nNyQia` reran `make integration-juicefs`
with OmniChunkStore `d5197ffe` and JuiceFS `893c8803`. It reused the test
environment image, built from the mounted JuiceFS and SDK sources, and
passed the entire TCP suite. Its log records the commits and cluster
binary hashes. `go-rdma-final.SwHOiR` passed forced-RDMA Mutable and
Immutable operations, in-flight close, and same-handle reconnect against
three RDMA-only OSDs built with the final native cleanup changes.

`go-rdma-live-fallback.FSPc6Y` exercised the tagged Go DataRPC with real
Soft-RoCE and TCP backends. RDMA CM rejected the unused RDMA endpoint,
the native backend reported `ErrConnect`, and `auto` completed the same
leader query through the live TCP listener. This checks transport fallback,
not an injected Monitor endpoint update or a replay of a submitted write.

`go-rdma-live-deadline-fixed.VRglqv` passed the tagged SDK unit tests and
the paused-peer deadline test: the caller returned `DeadlineExceeded`,
then the same handle completed another RPC after the peer resumed. The
test does not trace the precise completion phase of the timed-out RPC.
The separate diagnostic build in `go-rdma-late-completion.AuMLzc` logged
the Native callback's deadline comparison and result. `relinked.log`
shows the warm-up RPC completing on time, the timed-out RPC completing
successfully after its deadline, and the next RPC completing on time on
the same handle. The diagnostic logging is not part of the production build.
`go-rdma-partial-init.DdUdjo/fixed.log` records 16 injected CQ creation
failures after opening the verbs device and allocating its protection
domain. Initialization returned `OMNI_RDMA_UNAVAILABLE` with a null handle
and no increase in open descriptors; four subsequent create/close cycles
passed in the same process. This tests CQ failure, not every verbs failure.

Run the opt-in Native lifecycle tests from `sdk/go` with the same CGO and
library settings. Use a disposable three-OSD lab with Mutable pool 1; the
deadline test sends `SIGSTOP` and `SIGCONT` to the specified test OSD, so
the test process must share the peer's PID namespace and have permission
to signal it. Do not point it at a shared or production OSD.

```sh
OMNISTORE_RDMA_TEST_ENDPOINT="$test_rdma_endpoint" \
OMNISTORE_RDMA_TEST_PEER_PID="$test_osd_pid" \
OMNISTORE_RDMA_TEST_REJECT_ENDPOINT="$unused_rdma_endpoint" \
OMNISTORE_TCP_TEST_ENDPOINT="$test_tcp_endpoint" \
go test -count=1 -tags omnistore_rdma ./internal/transport/datardma \
  -run '^TestLive(DialFallsBack|DeadlineThenResume|CloseWhilePeerPaused)$'
```

`go-rdma-live-regression.6lzHr8/run.log` records all three tests passing
from the repository source, after both the pure-Go and tagged SDK suites.
`go-rdma-concurrent-targets.bS3bof/run.log` records three passing runs of
`TestLiveConcurrentEndpoints` with `OMNISTORE_RDMA_TEST_ENDPOINTS` set to
the three space-separated RDMA addresses published by the Monitor. Each
run used one Native handle and started two calls to each of the three
OSDs concurrently, then closed the handle.

Three-replica Soft-RoCE/AIO: `comm-mixed.7WERrBxx` passed dual listeners,
forced RDMA replication and TCP Go SDK Mutable data operations. After the
Payload change, `comm-auto-mixed.fv2Go4LM` passed the same SDK operations
with two dual-listener OSDs and one TCP-only OSD under `auto`. Both runs
verified Monitor endpoint publication and cleanly stopped the OSDs.
Protobuf framing, TCP client/server, RDMA pool and Go SDK unit tests passed.

After explicit remote-Shard identity was added, `comm-shard-relocation.gr4gUmSd`
passed TCP/AIO Immutable SDK operations, required-follower loss and recovery
with one follower restarting on a new port. `comm-shard-dual.41cvCjnh` passed
three dual listeners, forced RDMA replication, Mutable TCP SDK read/write,
and a 128 KiB RDMA Echo against each OSD. Both used the Monitor with typed
endpoint validation. These runs precede the shared-dial and Raft failure
retirement changes and do not validate the final binary.

With both changes present, `test_controlplane_view` verified remote Shard
isolation, independent TCP/RDMA retirement, shared-channel reuse and
concurrent dial coalescing. On the same ChunkServer build,
`comm-shared-dual.cj2vJWsV` passed the dual-listener Mutable SDK and RDMA
Echo checks, and `comm-shared-relocation.dZze4GBl` passed Immutable
contract, follower loss, endpoint replacement and SDK recovery checks.

`comm-fallback-metrics-final.YsOe4ATc` passed with the same build and
unreachable RDMA advertisements: the Mutable PG became active, TCP SDK
read/write passed, and cache-hit metrics reported TCP rather than RDMA.
`comm-rdma-bounded-final` passed RDMA-only Mutable recovery with a 5 MiB
payload pool. The server recorded capacity expiry; one writer exhausted
its bounded retry budget, the other recovered on its original connection,
completed 128 writes and passed independent readback. The harness accepts
either writer as the recovering one and still requires an observed
rejection and readback. Both runs completed OSD shutdown.

`comm-auto-mixed-final.ZGDz61HE` passed the TCP SDK Mutable regression
with two dual-listener OSDs and one TCP-only OSD under `auto`.
`comm-rdma-drain-pool.u4LPJnmd` sent SIGTERM to an RDMA leader after the
client reported write progress: the client reported failure, the server
unregistered its pollers, and all OSDs returned zero. This does not pin
the signal to a specific DMA phase. The preceding 5 MiB experiment
aborted before SIGTERM due to capacity rejection and is not drain evidence.
`comm-juicefs-shared.B4LHvNNS` passed `make integration-juicefs` against
the same ChunkServer and Monitor build, with TCP/AIO and Redis. Logs and
binary hashes are recorded in the lab directory.

`comm-legacy-final.EwXgR11v` rebuilt and ran all 22 C++ unit targets from
`tests/Makefile`, then passed the three-replica TCP SDK test with just the
legacy `transport_mode: tcp` policy and no RDMA device. `comm-go-final.qzbWgYC7`
passed the CLI, Monitor, Go SDK and robustness Go tests without network access.
`comm-immutable-restart-final.C5tmDBf7` passed the Immutable SDK contract,
required replica loss and all-replica crash/restart on the original disks.
After the RDMA admission classification fix, `comm-rdma-outcome.lGB4NFUe`
rebuilt the ChunkServer and passed the control-plane/cache, RDMA pool, TCP
client and Protobuf frame regressions. `comm-rdma-unsent-probe.9Odfjgqe`
used `OMNISTORE_PG_VERIFY_UNSENT=1` in the native client to verify an
oversized method name returns `not_sent` on each dual-listener OSD.
To repeat the probe, build the existing `snapshot_pg_stress` target and
run it once per OSD against its **advertised RDMA** address and port:

```sh
OMNISTORE_PG_VERIFY_UNSENT=1 OMNISTORE_PG_MODE=echo OMNISTORE_PG_IO_SIZE=131072 \
  timeout 60 build/tests/snapshot_pg_stress --no-pci --no-huge -s 512 \
  -m "$core_mask" -r "$rpc_socket" -C "$rdma_config" \
  -I "$osd_id" -o "$rdma_address" -t "$rdma_port" -P 1 -G 0
```
Use an unused SPDK RPC socket and a config for the test RDMA device/GID.
Require exit status zero on every target; a timeout is not a pass.

`comm-rdma-forced-final.vU1E6TAw` held the PG in `creating` with
unreachable RDMA addresses and available TCP listeners under forced RDMA.
The post-classification `auto` control (`comm-rdma-outcome-rerun.aIGTpQxz`)
passed TCP SDK I/O and reported only TCP cache hits. On the same build,
`comm-rdma-outcome-rerun.VDNrUpNx` recorded an RDMA capacity rejection;
both writers finished on their original connections and both objects passed
readback. `make proto-check` also passed with protoc 3.12.4 and Go 1.25.10.

With unreachable advertised RDMA addresses and valid TCP listeners on all
three OSDs, `comm-cache-regression.0HpKWCCB` passed after the cache removal
change: `auto` reached an active PG, the TCP SDK Mutable regression passed,
and all OSDs exited normally. The previous binary's forced-RDMA control,
`comm-rdma-forced-negative.VPC1hm3c`, exhausted RDMA dial retries and left
the PG in `creating` throughout 100 one-second polling iterations; all
three OSDs exited normally. These labs use Soft-RoCE and AIO and require
adequate container memlock for RDMA memory registration. They do not measure
physical RDMA or NVMe performance.

The current Monitor and SDK passed `go test ./...` in their respective
modules. `comm-tcp-v1.z5zxgJei` verified one typed TCP endpoint per OSD,
Mutable SDK reads and writes, and clean OSD shutdown with no RDMA device
passed to the container.

`comm-juicefs-fresh.892BoFzI` passed `make integration-juicefs` using the
current Monitor, CLI, ChunkServer and SDK, with three TCP/AIO OSDs and
Redis metadata. The suite exercised object, chunk cache, filesystem,
VFS, gateway, compaction and command integration cases.

`comm-juicefs-current.TfGqqQLA` reran the full suite with the latest
ChunkServer and offline-rebuilt Monitor and CLI, reusing the existing
JuiceFS test image. It exited zero and removed its temporary Compose project.
`postfix-juicefs.kdvaYCio` also passed the full suite after the Immutable
Prepare backpressure fix, using the same offline-built Go components.

`comm-immutable-default-pool.pMzgw0QI` passed the Immutable SDK contract,
required-follower loss and all-replica crash/restart cases on the original
AIO disks, including readback, conflict and tombstone checks. The matching
5 MiB payload-pool run (`comm-immutable-restart.WKkGeX1U`) failed during
concurrent Put and listing before any replica fault. The default 128 MiB
run passed with unchanged assertions and timeouts. A pre-fix recovery
probe also failed to read acknowledged data after pressure. Prepare now
returns retryable busy when its payload allocation fails before any write,
rather than freezing the PG as it does for potentially dirty storage failures.
`comm-immutable-low-fixed.0ijoKgDY` passed the unchanged 5 MiB contract,
serial read/write after pressure without restart, required-replica loss,
and all-replica crash/restart on the original disks.

The fixed ChunkServer also passed TCP-only (`postfix-comm-legacy-tcp.3JdDYvkL`),
dual listeners and forced RDMA replication (`postfix-comm-dual-rpc.yEwPaEJB`),
and mixed deployment (`postfix-comm-auto-mixed-final.2y1wu3Me`). In
`postfix-rdma-capacity.NMpHu2j6`, RDMA-only data traffic hit real payload
capacity rejections, both writers finished without redialing, and both
objects passed readback. The earlier `postfix-comm-rdma-only-final.uRcLUi6T`
attempt omitted `RXE_ADDRESS` and did not run its clients.

On the fixed build, `postfix-cpp.v2yK1aYa` rebuilt and passed all 22 C++
unit executables. `postfix-rdma-drain.oicqd9PP` stopped the Leader during
native RDMA writes, observed a client connection failure and Poller
unregistration, and checked clean exits for all OSDs.

`comm-rdma-only.gHWfW9fe` verified three RDMA-only advertised data
endpoints on Soft-RoCE/AIO. Under concurrent writes with a 5 MiB payload
pool, the RDMA server rejected requests whose capacity wait expired; one
writer returned an error, while the other recovered on the same connection
and finished. A separate RDMA reader verified the data, and all OSDs exited
normally. This exercises the Mutable RDMA pressure path, not Immutable
pressure recovery or shutdown with RPCs in flight.

`comm-endpoint-fixed.GMuYkF0x` verified a fast restart with new TCP ports
while the Monitor still considered the OSDs up. The Monitor published all
three replacement endpoints, the old listeners refused connections, and
the Immutable restart readback and tombstone assertions passed. An unchanged
Boot remains a heartbeat refresh without an OSD-map version change.

`comm-dial-bound.9XkARr9y` passed the automatic TCP fallback regression
after bounding backend dials, including superseded attempts. This run
does not saturate the new dial limit.

In `comm-rdma-drain.gShVQINp`, a `SIGTERM` stopped the RDMA Leader after
the writer had reported 10 of 8192 writes. The client received a transport
failure, the server unregistered its RDMA pollers, and all OSDs exited with
status zero. This exercises shutdown during a write workload; it does not
pin the exact DMA or business-completion phase at signal delivery. The TCP
server unit test covers delayed business completion after disconnect and
graceful stop. `comm-live-reconnect.x4o31TAZ` verified that two running
Immutable Primaries resumed replication after their shared follower
restarted on the original disk with a different TCP port. The control-plane
unit test verifies that a stale OSD map cannot overwrite a newer route and
that the new snapshot retains both typed endpoints. Endpoint replacement
with pending dials is covered at the completion-handler level by a
deterministic unit test: a superseded success cannot replace the current
channel, and reentrant removal prevents later coalesced waiters from
receiving it. The test also checks rejection at the dial limit and slot
release after a superseded failure; it does not saturate a real backend.
`comm-live-dial-retry.eIYg2XUe` additionally used the optional
`OMNISTORE_TEST_LIVE_DIAL_MASK=0x1` mode of `test_controlplane_view` in
the Linux SPDK builder. It sets the counter to the limit, checks rejection,
releases one slot through the stale completion path, then requires a real
loopback TCP connection through the SPDK Poller and checks slot return.
The mask must select an available core; this mode reserves 2 GiB and uses
no PCI devices or huge pages. It does not open thousands of connections.
`comm-callback-recheck.Y1ZAU7H9`
repeated the live Follower replacement successfully after making each
coalesced waiter recheck the published channel after earlier callbacks.

`comm-legacy-tcp.3uAiI97U` passed the three-replica TCP workload with only
the legacy `transport_mode: tcp` selector and no RDMA device available.

`comm-dual-rpc.kRmkYiuw` used all three dual listeners with forced RDMA
replication. TCP SDK Mutable I/O passed, and the native client verified a
128 KiB RDMA echo on every OSD's advertised RDMA endpoint. All three OSDs
exited normally.

The current ChunkServer build was rerun in `comm-legacy-tcp-final.pcXbFlJB`
(legacy TCP-only without RDMA devices), `comm-dual-rpc-final.PlUakI9o`
(TCP SDK I/O with forced RDMA replication and native RDMA echo on all
three OSDs), and `comm-immutable-restart-current.pnaFR2oy` (Immutable
contract, required replica unavailable, and all-replica crash/restart on
the original disks). All three runs passed with existing Monitor, CLI,
and SDK test binaries. `comm-cpp-final.CRvbeaH3/unit.log` records all 22
C++ unit executables listed by `tests/Makefile` passing; the build does
not register them with CTest.

An offline rebuild from the same worktree produced Monitor, CLI, and the
tagged SDK integration test in `comm-go-cached-vcs.MuK2ClJu`; its logs
record passing CLI, Monitor, SDK, and robustness tests, and
`artifacts.sha256` identifies the Go binaries. With those binaries and
the current ChunkServer, the `coherent-comm-legacy-tcp.3nUGM7Of`,
`coherent-comm-dual-rpc.iN0cJY0y`, `coherent-comm-auto-mixed-final.qqyD1OoA`,
and `coherent-comm-immutable-restart-final.kGl0Qu5F` labs all passed.

`comm-partial-listener-host.sEQ8klYb` exercised startup rollback with an
isolated healthy Monitor, TCP replication, and a deliberately invalid RDMA
device. The TCP listener started, RDMA startup failed while allocating its
protection domain, and the OSD stopped its cache and storage before exiting
with status 251 (the process exit status for `-EIO`, not a timeout or signal).
Monitor showed only an allocated OSD ID, with no address and with both `up`
and `in` false; no usable endpoint was published. The earlier attempts
`comm-partial-listener.poW2Q3Vn` and `comm-partial-listener-retry.VgPqoGlh`
did not reach listener startup and are not rollback evidence.

## Verification limits

Soft-RoCE and AIO establish functional behavior, not physical RNIC/NVMe
performance or an io_uring result on this restricted runner. Shutdown was
tested during active writes, but not with the signal pinned to a specific
DMA phase. The live dial test seeds the limit counter; it does not measure
behavior with 4096 simultaneous real dials. Heavyweight Client replication
is intentionally outside V1.
