# Traces

The trace layer uses the OpenTelemetry Go API and its W3C `traceparent`
propagator. The application or deployment is responsible for installing an
OpenTelemetry SDK/exporter and collector; storage requests must carry only
trace metadata, never object data or high-cardinality Prometheus labels.

Recommended policy:

- sample normal traffic;
- retain errors and slow requests;
- propagate context through each protocol boundary; the SDK and Monitor
  support is enabled, and the shared data-plane protobuf requests carry
  `traceparent` into the ChunkServer boundary;
- keep trace attributes bounded (`operation`, `transport`, `result`, `pg_id`).

The SDK and Monitor extract W3C context and create local child spans. The
ChunkServer uses the official OpenTelemetry C++ SDK with the OTLP/gRPC exporter
when `OTEL_EXPORTER_OTLP_ENDPOINT` is configured. Its data requests create
server spans and preserve the incoming `traceparent`; without an endpoint the
official no-op provider is used. The Docker observability overlay connects OSD
spans to the shared OTel Collector and Jaeger instance.

ChunkServer uses asynchronous batch export. Set `OTEL_TRACES_SAMPLER` to
`always_off`, `traceidratio`, or `parentbased_traceidratio` to adjust sampling.
For ratio samplers, set `OTEL_TRACES_SAMPLER_ARG` to a number in [0, 1].
The default samples all spans when an exporter endpoint is configured.
Set `OTEL_TRACES_EXPORTER=none` to disable export.
