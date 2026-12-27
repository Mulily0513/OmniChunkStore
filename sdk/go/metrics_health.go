package omnistore

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"omnistorage/sdk/go/internal/health"
)

type osdHealthMetrics struct {
	tracker  *health.Tracker
	requests *prometheus.Desc
	bytes    *prometheus.Desc
	latency  *prometheus.Desc
	state    *prometheus.Desc
}

func newOSDHealthMetrics(tracker *health.Tracker) *osdHealthMetrics {
	return &osdHealthMetrics{
		tracker:  tracker,
		requests: prometheus.NewDesc("omnistore_sdk_osd_inflight_requests", "Tracked data requests in flight per OSD.", []string{"osd"}, nil),
		bytes:    prometheus.NewDesc("omnistore_sdk_osd_inflight_bytes", "Requested payload bytes in flight per OSD.", []string{"osd"}, nil),
		latency:  prometheus.NewDesc("omnistore_sdk_osd_latency_ewma_seconds", "EWMA of successful tracked requests per OSD and direction; zero means no sample.", []string{"osd", "operation"}, nil),
		state:    prometheus.NewDesc("omnistore_sdk_osd_health_state", "Local SDK health: 0 healthy, 1 degraded, 2 probing, 3 isolated.", []string{"osd"}, nil),
	}
}

func (metrics *osdHealthMetrics) Describe(out chan<- *prometheus.Desc) {
	out <- metrics.requests
	out <- metrics.bytes
	out <- metrics.latency
	out <- metrics.state
}

func (metrics *osdHealthMetrics) Collect(out chan<- prometheus.Metric) {
	metrics.tracker.Visit(time.Now(), func(id int32, stats health.Snapshot) {
		osd := strconv.FormatInt(int64(id), 10)
		out <- prometheus.MustNewConstMetric(metrics.requests, prometheus.GaugeValue, float64(stats.Inflight), osd)
		out <- prometheus.MustNewConstMetric(metrics.bytes, prometheus.GaugeValue, float64(stats.Bytes), osd)
		out <- prometheus.MustNewConstMetric(metrics.latency, prometheus.GaugeValue, stats.ReadLatency.Seconds(), osd, "read")
		out <- prometheus.MustNewConstMetric(metrics.latency, prometheus.GaugeValue, stats.WriteLatency.Seconds(), osd, "write")
		out <- prometheus.MustNewConstMetric(metrics.state, prometheus.GaugeValue, float64(stats.State), osd)
	})
}
