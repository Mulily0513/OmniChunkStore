# Dashboards

Grafana dashboards belong here and should consume only the stable metric names
listed in [`../metrics/catalog.yml`](../metrics/catalog.yml). Keep dashboard
queries free of object IDs, chunk IDs, request IDs, and trace IDs so dashboard
cardinality remains bounded.

The dashboard set should cover three rows:

- SDK: request rate, retries, p95 request duration, and p95 `placement` versus
  `data_rpc` stage duration.
- Monitor: request rate, errors, in-flight requests, and p95 request/stage
  duration by bounded operation name.
- ChunkServer: request p95/error rate and p95 of each data-path stage.

Keep the dashboard queries free of object IDs, chunk IDs, request IDs, and
trace IDs. Use the trace UI or the profiling scripts for an individual request
or process investigation.
