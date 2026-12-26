package omnistore

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/trace"
)

// Config contains transport-independent client configuration.
type Config struct {
	Monitors       []string
	PoolID         uint64
	DialTimeout    time.Duration
	RequestTimeout time.Duration
	// NativeRequestTimeout bounds the complete native request, including retries.
	// Zero retains the transport-only timeout and any caller deadline.
	NativeRequestTimeout time.Duration
	// BackupRead optionally enables one speculative native data read per request.
	BackupRead    BackupReadConfig
	DataTransport string
	// MaxRetries is the number of retries after the first attempt. A value of
	// zero still performs one request.
	MaxRetries int
	// ConnectionsPerOSD bounds concurrent data-plane RPCs to each endpoint.
	// Zero uses the default (4); valid explicit limits are 1 through 64.
	ConnectionsPerOSD int
	// NativePayloadSlots sizes the registered RDMA payload region in 4 MiB
	// slots. Zero uses eight; valid explicit limits are 2 through 32.
	NativePayloadSlots int
	// MetricsRegisterer enables SDK metrics when supplied. The SDK never
	// creates an HTTP endpoint or registers against the process-global
	// registry by itself.
	MetricsRegisterer prometheus.Registerer
	// TracerProvider optionally scopes SDK spans to the caller's provider. If
	// nil, the current OpenTelemetry global provider is used.
	TracerProvider trace.TracerProvider
}

type BackupReadConfig struct {
	// Inflight limits concurrent speculative read groups. Zero disables backup reads.
	Inflight int32
	// PerOSD limits concurrent speculative requests to each OSD. Zero uses one.
	PerOSD int
	// Delay is fixed when positive; zero adapts to observed replica latency.
	Delay time.Duration
}
