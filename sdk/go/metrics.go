/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package omnistore

import (
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"omnistorage/sdk/go/internal/immutable"
	"omnistorage/sdk/go/internal/transport"
)

// sdkMetrics is deliberately private: the SDK emits bounded, reusable metric
// families, while the application owns the registry and the /metrics server.
const (
	payloadNativeCopy = iota
	payloadReadInto
	payloadReadLease
	payloadWriteLease
	payloadPathCount
)

type sdkMetrics struct {
	payloadOps          [payloadPathCount]prometheus.Counter
	payloadBytes        [payloadPathCount]prometheus.Counter
	requests            *prometheus.CounterVec
	duration            *prometheus.HistogramVec
	stageDuration       *prometheus.HistogramVec
	objectStageDuration *prometheus.HistogramVec
	bytes               *prometheus.CounterVec
	tcpWireBytes        *prometheus.CounterVec
	requestSize         *prometheus.HistogramVec
	retries             *prometheus.CounterVec
	replicaAttempts     [immutable.ReplicaAttemptCount]prometheus.Counter
	backupLaunched      prometheus.Counter
	backupWon           prometheus.Counter
}

type nativePoolMetrics struct {
	pool     transport.PayloadPoolReporter
	slots    *prometheus.Desc
	leases   *prometheus.Desc
	rejected *prometheus.Desc
}

func newNativePoolMetrics(pool transport.PayloadPoolReporter) *nativePoolMetrics {
	return &nativePoolMetrics{pool: pool,
		slots:    prometheus.NewDesc("omnistore_sdk_native_pool_slots", "Registered 4 MiB payload slots by state.", []string{"state"}, nil),
		leases:   prometheus.NewDesc("omnistore_sdk_native_pool_leases", "Native payload slots held by read or write owners.", []string{"operation"}, nil),
		rejected: prometheus.NewDesc("omnistore_sdk_native_pool_allocation_failures_total", "Native payload allocation attempts rejected at capacity.", []string{"operation"}, nil),
	}
}

func (metrics *nativePoolMetrics) Describe(out chan<- *prometheus.Desc) {
	out <- metrics.slots
	out <- metrics.leases
	out <- metrics.rejected
}

func (metrics *nativePoolMetrics) Collect(out chan<- prometheus.Metric) {
	usage := metrics.pool.PayloadPoolUsage()
	if usage.Capacity == 0 {
		return
	}
	out <- prometheus.MustNewConstMetric(metrics.slots, prometheus.GaugeValue, float64(usage.Capacity), "capacity")
	out <- prometheus.MustNewConstMetric(metrics.slots, prometheus.GaugeValue, float64(usage.Free), "free")
	out <- prometheus.MustNewConstMetric(metrics.slots, prometheus.GaugeValue, float64(usage.Capacity-usage.Free), "used")
	out <- prometheus.MustNewConstMetric(metrics.slots, prometheus.GaugeValue, float64(usage.Peak), "peak")
	out <- prometheus.MustNewConstMetric(metrics.leases, prometheus.GaugeValue, float64(usage.Reads), "read")
	out <- prometheus.MustNewConstMetric(metrics.leases, prometheus.GaugeValue, float64(usage.Writes), "write")
	out <- prometheus.MustNewConstMetric(metrics.rejected, prometheus.CounterValue, float64(usage.ReadFailures), "read")
	out <- prometheus.MustNewConstMetric(metrics.rejected, prometheus.CounterValue, float64(usage.WriteFailures), "write")
}

func newSDKMetrics(registerer prometheus.Registerer) (*sdkMetrics, error) {
	if registerer == nil {
		return nil, nil
	}
	m := &sdkMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "omnistore",
			Subsystem: "sdk",
			Name:      "requests_total",
			Help:      "Number of OmniStore SDK operations completed.",
		}, []string{"operation", "result"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "omnistore",
			Subsystem: "sdk",
			Name:      "request_duration_seconds",
			Help:      "OmniStore SDK operation duration in seconds.",
		}, []string{"operation"}),
		stageDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "omnistore",
			Subsystem: "sdk",
			Name:      "stage_duration_seconds",
			Help:      "OmniStore SDK stage duration in seconds.",
			// Include sub-millisecond transport stages, not only HTTP-scale
			// default buckets whose first boundary is five milliseconds.
			Buckets: []float64{0.000001, 0.000005, 0.00001, 0.00005, 0.0001,
				0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10, 60},
		}, []string{"operation", "stage", "result"}),
		objectStageDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "omnistore",
			Subsystem: "sdk",
			Name:      "object_stage_duration_seconds",
			Help:      "SDK transport stage completion wait by requested read range or write payload size; overlaps aggregate stages.",
			Buckets: []float64{0.000001, 0.000005, 0.00001, 0.00005, 0.0001,
				0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10, 60},
		}, []string{"operation", "stage", "size_class", "result"}),
		bytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "omnistore",
			Subsystem: "sdk",
			Name:      "bytes_total",
			Help:      "Logical request and response bytes at the OmniStore SDK operation boundary.",
		}, []string{"operation", "direction"}),
		tcpWireBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "omnistore",
			Subsystem: "sdk",
			Name:      "tcp_wire_bytes_total",
			Help:      "Data RPC frame bytes written to or read from TCP sockets, including partial I/O; excludes TCP/IP headers and retransmissions.",
		}, []string{"operation", "direction"}),
		requestSize: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "omnistore",
			Subsystem: "sdk",
			Name:      "request_size_bytes",
			Help:      "Logical SDK request size: requested read bytes or write payload, excluding replica retries.",
			Buckets:   []float64{4096, 32768, 131072, 262144, 1048576, 4194304},
		}, []string{"operation"}),
		retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "omnistore",
			Subsystem: "sdk",
			Name:      "retries_total",
			Help:      "Retry attempts performed by OmniStore SDK operations.",
		}, []string{"operation"}),
	}
	payloadOps := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "omnistore", Subsystem: "sdk", Name: "payload_path_total",
		Help: "Immutable payload operations by SDK copy or lease stage.",
	}, []string{"stage"})
	payloadBytes := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "omnistore", Subsystem: "sdk", Name: "payload_path_bytes_total",
		Help: "Immutable logical payload bytes copied or leased at the SDK boundary.",
	}, []string{"stage"})
	for index, stage := range [payloadPathCount]string{"native_prepare_copy", "go_read_into_copy", "native_read_lease", "native_write_lease"} {
		m.payloadOps[index] = payloadOps.WithLabelValues(stage)
		m.payloadBytes[index] = payloadBytes.WithLabelValues(stage)
	}
	backup := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "omnistore", Subsystem: "sdk", Name: "backup_reads_total",
		Help: "Speculative reads launched and speculative replies selected as the result.",
	}, []string{"event"})
	m.backupLaunched = backup.WithLabelValues("launched")
	m.backupWon = backup.WithLabelValues("won")
	replicaAttempts := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "omnistore", Subsystem: "sdk", Name: "replica_read_attempts_total",
		Help: "Admitted replica Read or Stat attempts by role, excluding EC fragment requests and transport retries.",
	}, []string{"role"})
	m.replicaAttempts[immutable.ReplicaInitial] = replicaAttempts.WithLabelValues("initial")
	m.replicaAttempts[immutable.ReplicaBackup] = replicaAttempts.WithLabelValues("backup")
	m.replicaAttempts[immutable.ReplicaFailover] = replicaAttempts.WithLabelValues("failover")
	for _, collector := range []prometheus.Collector{payloadOps, payloadBytes, m.requests, m.duration, m.stageDuration, m.objectStageDuration, m.bytes, m.tcpWireBytes, m.requestSize, m.retries, backup, replicaAttempts} {
		if err := registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("register SDK metric: %w", err)
		}
	}
	return m, nil
}

func (m *sdkMetrics) observeReplicaAttempt(attempt immutable.ReplicaAttempt) {
	m.replicaAttempts[attempt].Inc()
}

func (m *sdkMetrics) observeTCPWire(operation string, sent, received int64) {
	if sent > 0 {
		m.tcpWireBytes.WithLabelValues(operation, "request").Add(float64(sent))
	}
	if received > 0 {
		m.tcpWireBytes.WithLabelValues(operation, "response").Add(float64(received))
	}
}

func (m *sdkMetrics) observePayloadPath(stage int, bytes int) {
	if m != nil && bytes != 0 {
		m.payloadOps[stage].Inc()
		m.payloadBytes[stage].Add(float64(bytes))
	}
}

func objectSizeClass(size uint64) string {
	switch {
	case size == 0:
		return "empty"
	case size <= 256*1024:
		return "le_256k"
	case size <= 1024*1024:
		return "le_1m"
	case size <= 4*1024*1024:
		return "le_4m"
	default:
		return "gt_4m"
	}
}

func (m *sdkMetrics) observeObjectStageDuration(operation, stage string, size uint64, elapsed time.Duration, err error) {
	if m == nil {
		return
	}
	result := "ok"
	if err != nil {
		result = "error"
	}
	m.objectStageDuration.WithLabelValues(operation, stage, objectSizeClass(size), result).Observe(elapsed.Seconds())
}

func (m *sdkMetrics) observeStage(operation, stage string, started time.Time, err error) {
	if m == nil {
		return
	}
	m.observeStageDuration(operation, stage, time.Since(started), err)
}

func (m *sdkMetrics) observeStageDuration(operation, stage string, elapsed time.Duration, err error) {
	if m == nil {
		return
	}
	result := "ok"
	if err != nil {
		result = "error"
	}
	m.stageDuration.WithLabelValues(operation, stage, result).Observe(elapsed.Seconds())
}

func (m *sdkMetrics) codingObserver(operation, stage string) immutable.CodingObserver {
	if m == nil {
		return nil
	}
	return func(elapsed time.Duration, err error) {
		m.observeStageDuration(operation, stage, elapsed, err)
	}
}

func (m *sdkMetrics) observe(operation string, started time.Time, requestBytes, responseBytes uint64, retries int, err error) {
	if m == nil {
		return
	}
	result := "ok"
	if err != nil {
		result = "error"
	}
	m.requests.WithLabelValues(operation, result).Inc()
	m.duration.WithLabelValues(operation).Observe(time.Since(started).Seconds())
	if requestBytes > 0 {
		m.bytes.WithLabelValues(operation, "request").Add(float64(requestBytes))
		m.requestSize.WithLabelValues(operation).Observe(float64(requestBytes))
	}
	if responseBytes > 0 {
		m.bytes.WithLabelValues(operation, "response").Add(float64(responseBytes))
	}
	if retries > 0 {
		m.retries.WithLabelValues(operation).Add(float64(retries))
	}
}
