/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package observability

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics owns a private Prometheus registry for one Monitor process. Keeping
// a private registry avoids duplicate-registration panics when the Monitor
// changes leadership or when tests create more than one server in a process.
type Metrics struct {
	Registry *prometheus.Registry

	requests        *prometheus.CounterVec
	requestDuration *prometheus.HistogramVec
	stageDuration   *prometheus.HistogramVec
	inFlight        prometheus.Gauge
	clusterBytes    *prometheus.GaugeVec
	clusterIOPS     *prometheus.GaugeVec
}

type requestContextKey struct{}

type requestContext struct {
	metrics   *Metrics
	operation string
}

// NewMetrics creates the Monitor metrics registry and all stable metric
// families. Labels are deliberately limited to bounded operation/result
// values; object IDs and request IDs must never become Prometheus labels.
func NewMetrics() *Metrics {
	registry := prometheus.NewRegistry()
	m := &Metrics{
		Registry: registry,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "omnistore",
			Subsystem: "monitor",
			Name:      "requests_total",
			Help:      "Number of Monitor requests completed.",
		}, []string{"operation", "result"}),
		requestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "omnistore",
			Subsystem: "monitor",
			Name:      "request_duration_seconds",
			Help:      "Monitor request duration in seconds.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"operation"}),
		stageDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "omnistore",
			Subsystem: "monitor",
			Name:      "stage_duration_seconds",
			Help:      "Monitor request stage duration in seconds.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"operation", "stage", "result"}),
		inFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "omnistore",
			Subsystem: "monitor",
			Name:      "requests_in_flight",
			Help:      "Monitor requests currently being processed.",
		}),
		clusterBytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "omnistore",
			Subsystem: "monitor",
			Name:      "cluster_io_bytes",
			Help:      "Latest cluster logical I/O bytes per second from polled OSD samples.",
		}, []string{"direction"}),
		clusterIOPS: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "omnistore",
			Subsystem: "monitor",
			Name:      "cluster_iops",
			Help:      "Latest cluster logical IOPS from polled OSD samples.",
		}, []string{"direction"}),
	}

	registry.MustRegister(m.requests)
	registry.MustRegister(m.requestDuration)
	registry.MustRegister(m.stageDuration)
	registry.MustRegister(m.inFlight)
	registry.MustRegister(m.clusterBytes)
	registry.MustRegister(m.clusterIOPS)
	return m
}

// WithRequestContext attaches the bounded request operation to a context so
// lower-level Monitor packages can record their own stages without importing
// the gRPC server or passing metrics objects through every business function.
func WithRequestContext(ctx context.Context, metrics *Metrics, operation string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, requestContextKey{}, requestContext{metrics: metrics, operation: operation})
}

// TrackContextStage records a stage using the operation attached by the
// transport boundary. It is intentionally a no-op for internal calls that are
// not part of an RPC request.
func TrackContextStage(ctx context.Context, stage string) func(error) {
	if ctx == nil {
		return func(error) {}
	}
	value, ok := ctx.Value(requestContextKey{}).(requestContext)
	if !ok || value.metrics == nil {
		return func(error) {}
	}
	return value.metrics.TrackStage(value.operation, stage)
}

// TrackStage measures one bounded stage inside a Monitor request. Stages are
// named by code-owned values rather than request data, so metric cardinality
// remains bounded under arbitrary cluster-map traffic.
func (m *Metrics) TrackStage(operation, stage string) func(error) {
	if m == nil {
		return func(error) {}
	}
	started := time.Now()
	var once sync.Once
	return func(err error) {
		once.Do(func() {
			result := "ok"
			if err != nil {
				result = "error"
			}
			m.stageDuration.WithLabelValues(operation, stage, result).Observe(time.Since(started).Seconds())
		})
	}
}

// TrackRequest records one request. The returned function is safe to call
// exactly once and is intended to be deferred at the transport boundary.
func (m *Metrics) TrackRequest(operation string) func(error) {
	if m == nil {
		return func(error) {}
	}
	started := time.Now()
	m.inFlight.Inc()
	var once sync.Once
	return func(err error) {
		once.Do(func() {
			result := "ok"
			if err != nil {
				result = "error"
			}
			m.requests.WithLabelValues(operation, result).Inc()
			m.requestDuration.WithLabelValues(operation).Observe(time.Since(started).Seconds())
			m.inFlight.Dec()
		})
	}
}

// SetClusterIO updates the latest cluster-wide values exported by the
// existing OSD statistics path.
func (m *Metrics) SetClusterIO(readBytes, writeBytes, readIOPS, writeIOPS uint64) {
	if m == nil {
		return
	}
	m.clusterBytes.WithLabelValues("read").Set(float64(readBytes))
	m.clusterBytes.WithLabelValues("write").Set(float64(writeBytes))
	m.clusterIOPS.WithLabelValues("read").Set(float64(readIOPS))
	m.clusterIOPS.WithLabelValues("write").Set(float64(writeIOPS))
}
