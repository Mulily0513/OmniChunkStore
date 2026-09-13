package observability

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func TestMetricsRecordsRequest(t *testing.T) {
	m := NewMetrics()
	finish := m.TrackRequest("handle")
	time.Sleep(time.Millisecond)
	finish(nil)
	stageFinish := m.TrackStage("get_cluster_map", "handler")
	stageFinish(nil)

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}).ServeHTTP(recorder, request)
	body := recorder.Body.String()
	if !strings.Contains(body, "omnistore_monitor_requests_total") {
		t.Fatalf("metrics output does not contain request counter: %s", body)
	}
	if !strings.Contains(body, `operation="handle"`) {
		t.Fatalf("metrics output does not contain operation label: %s", body)
	}
	if !strings.Contains(body, "omnistore_monitor_stage_duration_seconds") {
		t.Fatalf("metrics output does not contain stage histogram: %s", body)
	}
}
