# OmniStore Observability

OmniStore uses three complementary signals:

- **Metrics** describe aggregate health and performance. Prometheus scrapes
  the Monitor endpoint at `/metrics`; component names and labels are defined
  in [`catalog.yml`](catalog.yml).
- **Traces** describe one request as it crosses component boundaries. The SDK
  and Monitor establish W3C `traceparent` contexts, and the shared data-plane
  protobuf contract carries that context into ChunkServer. The Monitor process
  exports spans through the official OpenTelemetry Jaeger exporter when
  `OTEL_EXPORTER_JAEGER_ENDPOINT` is configured. The deployment Compose file
  routes that exporter into the OpenTelemetry Collector, which then exports to
  Jaeger. This transport keeps the current embedded-etcd gRPC dependency
  intact; OTLP can be enabled after that dependency is modernized.
- **Profiling** describes CPU, allocation, blocking, and I/O behavior. Go
  exposes `net/http/pprof`; C++ profiling is collected out of process with
  `perf`/eBPF so the data path does not carry profiling branches.

The first implementation keeps the business path independent from Prometheus,
Grafana, or an exporter. Go components use the official OpenTelemetry API and
the Monitor uses the official Prometheus client. Dashboards and alert rules
consume the shared metric names rather than importing component internals.

## Runtime endpoints

| Component | Endpoint | Purpose |
| --- | --- | --- |
| Monitor | `http://<monitor>:3332/metrics` | control-plane metrics |
| Monitor | `http://<monitor>:3332/debug/pprof/` | optional Go profiling |
| ChunkServer | `http://<chunkserver>:9100/metrics` | data-plane request metrics |

### OSD SPDK pollers

Use the SPDK RPC method `thread_get_pollers` on the OSD's `osd.sock` Unix
socket. The application uses explicit `<module>_<responsibility>_poller`
names. SPDK's own pollers retain their library names.

| Owner | Poller | Responsibility |
| --- | --- | --- |
| OSD management | `cluster_map_poller` | Apply cluster map updates and deliver control-plane results |
| OSD management | `monitor_rpc_poller` | Advance asynchronous Monitor gRPC requests and completions |
| OSD management | `write_ring_gc_poller` | Reclaim expired RDMA Write Ring leases |
| OSD management | `io_statistics_poller` | Report data-plane I/O statistics |
| Data Shard | `rdma_server_cm_poller` | Handle RDMA server connection events |
| Data Shard | `rdma_server_io_poller` | Advance RDMA receives, reads, and replies |
| Data Shard | `rdma_client_io_poller` | Advance RDMA client connections and RPCs |
| Data Shard | `rdma_server_drain_poller` | Drain the RDMA server during shutdown |
| Data Shard | `rdma_client_drain_poller` | Drain the RDMA client during shutdown |
| Data Shard | `tcp_server_io_poller` | Accept sockets, advance RPC I/O, and drain on shutdown |
| Data Shard | `tcp_client_io_poller` | Advance TCP connections and RPC I/O after the first dial |
| Data Shard | `raft_heartbeat_poller` | Drive Raft timers and batched heartbeats |
| Data Shard | `raft_work_poller` | Advance Raft proposals and ready work |
| Data Shard | `raft_log_trim_poller` | Reclaim applied Raft log records from the Shard queue |
| LocalStore Shard | `blob_pool_replenish_poller` | Replenish the pool of free blobs |
| LocalStore Shard | `kv_store_persistence_poller` | Advance KV commits and checkpoints |
| Data Shard with metrics enabled | `spdk_metrics_poller` | Sample SPDK resource metrics |

Transport pollers reflect the configured transport. Drain pollers appear
during shutdown. Each Raft Shard registers one log-trim poller. It examines
at most eight queued logs every 5 ms. DiskLog enqueues eligible work on
state changes or attachment after recovery. An asynchronous trim keeps its
log open through completion.

From the repository root, verify selected names on a running TCP OSD:

```sh
python3 tests/integration/omnistore/cluster/check-poller-names.py \
  /path/to/osd.sock monitor_rpc_poller cluster_map_poller tcp_server_io_poller
```

For an OSD with two Raft Shards, pass `--count raft_log_trim_poller=2`
to check that the count stays fixed as PGs are created and deleted.

ChunkServer stage histograms use bounded `operation`, `stage`, and `result`
labels. The current stages are:

| Stage | Boundary measured |
| --- | --- |
| `rpc_dispatch` | RPC entry through PG lookup, leader/state checks, and shard dispatch |
| `object_lock` | Waiting for the per-object read/write/delete lock |
| `object_size_lookup` | Local logical-size lookup used to clip reads to the object's EOF |
| `raft_commit` | Time from the first log append in a batch until the Raft majority advances `commit_idx`; reads do not use this stage |
| `raft_wait` | Write/delete submission until the request finishes apply and its completion callback runs, excluding pre-submit lock and request setup |
| `log_append` (`operation="raft"`) | Local Raft log append completion, including the local durable log write |
| `appendentries_rpc` (`operation="raft"`) | AppendEntries request/response round trip to a replica, including event-loop dispatch |
| `appendentries_follower_append` (`operation="raft"`) | Total follower AppendEntries handling time through the local log append completion |
| `appendentries_follower_queue_wait` (`operation="raft"`) | Time an AppendEntries request waits in the follower's serialized append buffer before processing |
| `appendentries_follower_prepare` (`operation="raft"`) | Follower protobuf entry conversion, configuration handling, and Raft log-cache preparation before local log I/O |
| `appendentries_follower_log_io` (`operation="raft"`) | Follower durable Raft log append from local log I/O submission to completion |
| `log_blob_submit` (`operation="raft"`) | Synchronous time spent submitting a rolling-blob write to SPDK |
| `log_blob_io` (`operation="raft"`) | SPDK rolling-blob write used by the durable Raft log, excluding protobuf conversion and log-buffer preparation |
| `raft_apply` | State-machine apply time through localstore completion |
| `localstore` | The localstore request from submission until its completion callback |
| `backend_submit` | Synchronous time spent handing an aligned or staged object I/O to SPDK |
| `backend_io` | SPDK blob data I/O completion |
| `metadata_sync` | Logical-size metadata synchronization after a write |

These measurements intentionally do not add object IDs or PG IDs as metric
labels. Use traces or sampled logs for a single object/PG investigation.

The Raft log also exports `omnistore_chunkserver_raft_log_bytes_total` and
`omnistore_chunkserver_raft_log_batch_bytes`. Compare their rate and batch-size
distribution with `log_blob_io`: a small batch with a long completion time
points to fixed device latency, while large batches with proportional latency
point to throughput or queue-depth pressure.

The C++ data plane uses the official `prometheus-cpp` pull exporter. The
exporter is optional and starts only when `metrics_port` is non-zero in the OSD
configuration. It is isolated from the SPDK RPC listener and never changes the
storage result when metric collection fails.

## Optional deployment

From the repository root, the Compose overlay adds Prometheus, the
OpenTelemetry Collector, and Jaeger to the runtime network:

```sh
docker compose -f deploy/docker/compose/runtime.yml -f deploy/docker/compose/observability.yml \
  up -d prometheus omnistore-otel-collector jaeger
docker compose -f deploy/docker/compose/runtime.yml -f deploy/docker/compose/observability.yml \
  stop prometheus omnistore-otel-collector jaeger
```

Configuration is under [deploy/observability](../../deploy/observability).
See the [tracing contract](tracing.md) and the [profiling scripts](profiling.md).

The Go SDK exposes metrics only when the application passes a Prometheus
registerer through `Config.MetricsRegisterer`; it never starts an HTTP server
or owns the application's registry. Likewise, callers can pass an
OpenTelemetry `TracerProvider` through `Config.TracerProvider`. This keeps the
SDK suitable for JuiceFS, Silo, and other hosts without imposing a monitoring
deployment on them.

When the SDK metrics are enabled, `omnistore_sdk_stage_duration_seconds` also
separates the client-side transport path. `operation="placement"` includes
`monitor_dial` and `monitor_rpc`; the bounded operations `read`, `write`,
`put`, `stat`, `list`, `delete` (or `other` for unsupported RPC methods) include
`transport_request_marshal`, `transport_pool_wait`, `transport_connect`,
`transport_request_write`, `transport_response_read`, and
`transport_response_unmarshal`. These stages are intentionally emitted by the
SDK's existing Prometheus registerer rather than by a second metrics endpoint.

The JuiceFS OmniStore adapter can optionally own a dedicated SDK registry and
HTTP endpoint with `OMNISTORE_SDK_METRICS_ADDR=127.0.0.1:9598`; it is disabled
by default and closed with the adapter. `OMNISTORE_PERF_SDK_METRICS=1 make
performance` collects before/after SDK scrapes from the real mount worker.
This diagnostic run is excluded from throughput comparison baselines.

The Go SDK bounds concurrent RPCs per OSD with `Config.ConnectionsPerOSD`
(zero selects the default of 4; explicit limits are 1–64). The JuiceFS adapter
and test runners accept `OMNISTORE_SDK_CONNECTIONS_PER_OSD=16` for controlled
experiments. Raising this limit does not change replication or durable ACKs;
measure both pool wait and downstream response time before adopting a value.

## Cardinality rules

Do not use object IDs, chunk IDs, request IDs, or trace IDs as Prometheus
labels. They belong in trace attributes or sampled logs. Metric labels must be
bounded values such as operation, result, transport, and component.

## Performance investigation order

Use the same request and stage boundaries in every benchmark report:

1. Start with `omnistore_sdk_request_duration_seconds` and
   `omnistore_sdk_stage_duration_seconds`. A high `placement` stage points to
   Monitor discovery or PG-leader resolution; a high `data_rpc` stage points
   downstream. If the SDK registry is enabled, compare its transport child
   stages before attributing the delay to the OSD.
2. Compare the matching `omnistore_monitor_request_duration_seconds` and
   `omnistore_monitor_stage_duration_seconds` series. This separates a slow
   Monitor handler from a slow data request.
3. On the selected ChunkServer, inspect
   `omnistore_chunkserver_stage_duration_seconds` in this order:
   `rpc_dispatch`, `object_lock`, `raft_commit`, `raft_wait`,
   `appendentries_rpc`, `log_append`, `raft_apply`, `localstore`, `backend_io`,
   and `metadata_sync`.
4. For Raft replication specifically, compare
   `appendentries_follower_queue_wait`, `appendentries_follower_prepare`,
   `appendentries_follower_log_io`, `log_blob_submit`, and `log_blob_io` to
   distinguish follower queueing, protocol preparation, SPDK submission, and
   durable rolling-blob I/O.
5. Only after a stage is identified, collect an on-demand pprof or native
   profile. Metrics locate the boundary; traces explain one request; profiles
   explain CPU, allocation, blocking, or scheduler cost inside that boundary.

This order avoids guessing from a single end-to-end latency number and keeps
the always-on instrumentation low overhead.
