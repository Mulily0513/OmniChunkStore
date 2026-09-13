# OmniStore Observability

OmniStore uses three complementary signals:

- **Metrics** describe aggregate health and performance. Prometheus scrapes
  the Monitor endpoint at `/metrics`; component names and labels are defined
  in [`metrics/catalog.yml`](metrics/catalog.yml).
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

ChunkServer stage histograms use bounded `operation`, `stage`, and `result`
labels. The current stages are:

| Stage | Boundary measured |
| --- | --- |
| `rpc_dispatch` | RPC entry through PG lookup, leader/state checks, and shard dispatch |
| `object_lock` | Waiting for the per-object read/write/delete lock |
| `raft_commit` | Time from the first log append in a batch until the Raft majority advances `commit_idx`; reads do not use this stage |
| `raft_wait` | Write/delete submission until the request finishes apply and its completion callback runs, excluding pre-submit lock and request setup |
| `log_append` (`operation="raft"`) | Local Raft log append completion, including the local durable log write |
| `appendentries_rpc` (`operation="raft"`) | AppendEntries request/response round trip to a replica, including event-loop dispatch |
| `raft_apply` | State-machine apply time through localstore completion |
| `localstore` | The localstore request from submission until its completion callback |
| `backend_io` | SPDK blob data I/O completion |
| `metadata_sync` | Logical-size metadata synchronization after a write |

These measurements intentionally do not add object IDs or PG IDs as metric
labels. Use traces or sampled logs for a single object/PG investigation.

The C++ data plane uses the official `prometheus-cpp` pull exporter. The
exporter is optional and starts only when `metrics_port` is non-zero in the OSD
configuration. It is isolated from the SPDK RPC listener and never changes the
storage result when metric collection fails.

## Directory map

| Directory | Responsibility |
| --- | --- |
| `metrics/` | metric names, Prometheus scrape configuration, recording rules, and alerts |
| `traces/` | propagation and sampling contract |
| `profiling/` | pprof/perf collection entry points; profiling stays out of the data path |
| `dashboards/` | Grafana dashboard definitions, added incrementally with stable metrics |

The Go SDK exposes metrics only when the application passes a Prometheus
registerer through `Config.MetricsRegisterer`; it never starts an HTTP server
or owns the application's registry. Likewise, callers can pass an
OpenTelemetry `TracerProvider` through `Config.TracerProvider`. This keeps the
SDK suitable for JuiceFS, Silo, and other hosts without imposing a monitoring
deployment on them.

## Cardinality rules

Do not use object IDs, chunk IDs, request IDs, or trace IDs as Prometheus
labels. They belong in trace attributes or sampled logs. Metric labels must be
bounded values such as operation, result, transport, and component.

## Performance investigation order

Use the same request and stage boundaries in every benchmark report:

1. Start with `omnistore_sdk_request_duration_seconds` and
   `omnistore_sdk_stage_duration_seconds`. A high `placement` stage points to
   Monitor discovery or PG-leader resolution; a high `data_rpc` stage points
   downstream.
2. Compare the matching `omnistore_monitor_request_duration_seconds` and
   `omnistore_monitor_stage_duration_seconds` series. This separates a slow
   Monitor handler from a slow data request.
3. On the selected ChunkServer, inspect
   `omnistore_chunkserver_stage_duration_seconds` in this order:
   `rpc_dispatch`, `object_lock`, `raft_commit`, `raft_wait`,
   `appendentries_rpc`, `log_append`, `raft_apply`, `localstore`, `backend_io`,
   and `metadata_sync`.
4. Only after a stage is identified, collect an on-demand pprof or native
   profile. Metrics locate the boundary; traces explain one request; profiles
   explain CPU, allocation, blocking, or scheduler cost inside that boundary.

This order avoids guessing from a single end-to-end latency number and keeps
the always-on instrumentation low overhead.
