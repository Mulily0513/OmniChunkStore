/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package omnistore

import (
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// sdkMetrics is deliberately private: the SDK emits bounded, reusable metric
// families, while the application owns the registry and the /metrics server.
type sdkMetrics struct {
	requests      *prometheus.CounterVec
	duration      *prometheus.HistogramVec
	stageDuration *prometheus.HistogramVec
	bytes         *prometheus.CounterVec
	retries       *prometheus.CounterVec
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
			Buckets:   prometheus.DefBuckets,
		}, []string{"operation", "stage", "result"}),
		bytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "omnistore",
			Subsystem: "sdk",
			Name:      "bytes_total",
			Help:      "Bytes transferred by OmniStore SDK operations.",
		}, []string{"operation", "direction"}),
		retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "omnistore",
			Subsystem: "sdk",
			Name:      "retries_total",
			Help:      "Retry attempts performed by OmniStore SDK operations.",
		}, []string{"operation"}),
	}
	for _, collector := range []prometheus.Collector{m.requests, m.duration, m.stageDuration, m.bytes, m.retries} {
		if err := registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("register SDK metric: %w", err)
		}
	}
	return m, nil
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
	}
	if responseBytes > 0 {
		m.bytes.WithLabelValues(operation, "response").Add(float64(responseBytes))
	}
	if retries > 0 {
		m.retries.WithLabelValues(operation).Add(float64(retries))
	}
}
