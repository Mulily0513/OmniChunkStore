/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package omnistore

import (
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"omnistorage/sdk/go/internal/health"
)

func TestSDKOSDHealthMetricsUseTrackerState(t *testing.T) {
	var tracker health.Tracker
	now := time.Now().Add(-time.Second)
	old, _ := tracker.Begin(1, health.Read, 1, now.Add(-time.Hour), false)
	old.Finish(now.Add(-time.Hour+time.Millisecond), health.Success)
	previous, _ := tracker.Begin(7, health.Read, 1024, now.Add(-5*time.Millisecond), false)
	previous.Finish(now, health.Success)
	failed, _ := tracker.Begin(7, health.Write, 8192, now, true)
	failed.Finish(now, health.Failure)
	active, _ := tracker.Begin(7, health.Read, 4096, now, false)
	defer active.Finish(time.Now(), health.Neutral)
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(newOSDHealthMetrics(&tracker))
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{
		"omnistore_sdk_osd_inflight_requests":          1,
		"omnistore_sdk_osd_inflight_bytes":             4096,
		"omnistore_sdk_osd_health_state":               float64(health.Degraded),
		"omnistore_sdk_osd_latency_ewma_seconds/read":  .005,
		"omnistore_sdk_osd_latency_ewma_seconds/write": 0,
	}
	for _, family := range families {
		for _, metric := range family.Metric {
			name := family.GetName()
			for _, label := range metric.Label {
				switch label.GetName() {
				case "osd":
					if label.GetValue() != "7" {
						t.Fatalf("unexpected OSD: %s", label.GetValue())
					}
				case "operation":
					name += "/" + label.GetValue()
				}
			}
			if value, ok := want[name]; !ok || metric.GetGauge().GetValue() != value {
				t.Fatalf("unexpected metric %s: %v", name, metric)
			}
			delete(want, name)
		}
	}
	if len(want) != 0 {
		t.Fatalf("missing metrics: %v", want)
	}
}

func TestSDKMetricsAreOptionalAndBounded(t *testing.T) {
	if metrics, err := newSDKMetrics(nil); err != nil || metrics != nil {
		t.Fatalf("nil registerer should disable SDK metrics, got metrics=%v err=%v", metrics, err)
	}

	registry := prometheus.NewRegistry()
	metrics, err := newSDKMetrics(registry)
	if err != nil {
		t.Fatalf("create SDK metrics: %v", err)
	}
	metrics.observe("read", time.Now().Add(-time.Millisecond), 4096, 2048, 1, nil)
	metrics.observe("write", time.Now().Add(-time.Millisecond), 2048, 0, 0, errors.New("write failed"))
	metrics.observeStage("read", "placement", time.Now().Add(-time.Millisecond), nil)
	metrics.observeStageDuration("read", "transport_pool_wait", 10*time.Microsecond, nil)
	metrics.observeTCPWire("native_read", 78, 4128)

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather SDK metrics: %v", err)
	}
	want := map[string]bool{
		"omnistore_sdk_requests_total":           false,
		"omnistore_sdk_request_duration_seconds": false,
		"omnistore_sdk_request_size_bytes":       false,
		"omnistore_sdk_stage_duration_seconds":   false,
		"omnistore_sdk_bytes_total":              false,
		"omnistore_sdk_tcp_wire_bytes_total":     false,
		"omnistore_sdk_retries_total":            false,
	}
	for _, family := range families {
		if _, ok := want[family.GetName()]; ok {
			want[family.GetName()] = true
		}
		if family.GetName() == "omnistore_sdk_tcp_wire_bytes_total" {
			if len(family.Metric) != 2 || family.Metric[0].GetCounter().GetValue() != 78 || family.Metric[1].GetCounter().GetValue() != 4128 {
				t.Errorf("unexpected TCP wire byte counters: %v", family.Metric)
			}
		}
		if family.GetName() == "omnistore_sdk_request_size_bytes" {
			for _, metric := range family.Metric {
				if metric.Label[0].GetValue() == "read" &&
					(metric.GetHistogram().GetSampleSum() != 4096 || metric.GetHistogram().GetSampleCount() != 1) {
					t.Errorf("unexpected logical read request size: %v", metric)
				}
			}
		}
		if family.GetName() == "omnistore_sdk_stage_duration_seconds" {
			found := false
			for _, metric := range family.Metric {
				for _, label := range metric.Label {
					if label.GetName() == "stage" && label.GetValue() == "transport_pool_wait" {
						for _, bucket := range metric.GetHistogram().Bucket {
							if bucket.GetUpperBound() == 0.00005 && bucket.GetCumulativeCount() == 1 {
								found = true
							}
						}
					}
				}
			}
			if !found {
				t.Error("sub-millisecond transport sample was not represented in buckets")
			}
		}
	}
	for name, found := range want {
		if !found {
			t.Errorf("metric family %q was not collected", name)
		}
	}
}

func TestSDKObjectStageMetricsSeparateSizes(t *testing.T) {
	var disabled *sdkMetrics
	disabled.observeObjectStageDuration("read", "transport_pool_wait", 4096, time.Millisecond, nil)
	registry := prometheus.NewRegistry()
	m, err := newSDKMetrics(registry)
	if err != nil {
		t.Fatal(err)
	}
	m.observeObjectStageDuration("read", "transport_response_body_read", 128*1024, time.Millisecond, nil)
	m.observeObjectStageDuration("read", "transport_response_body_read", 4*1024*1024, 8*time.Millisecond, nil)
	m.observeObjectStageDuration("read", "transport_response_body_read", 4*1024*1024, time.Millisecond, errors.New("truncated"))
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, family := range families {
		if family.GetName() != "omnistore_sdk_object_stage_duration_seconds" {
			continue
		}
		for _, metric := range family.Metric {
			labels := map[string]string{}
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if len(labels) != 4 || labels["operation"] != "read" || labels["stage"] != "transport_response_body_read" {
				t.Fatalf("unexpected labels: %v", labels)
			}
			if metric.GetHistogram().GetSampleCount() != 1 {
				t.Fatalf("sizes/results merged: %v", metric)
			}
			seen[labels["size_class"]+"/"+labels["result"]] = true
		}
	}
	for _, key := range []string{"le_256k/ok", "le_4m/ok", "le_4m/error"} {
		if !seen[key] {
			t.Errorf("missing size/result %s", key)
		}
	}
}

func TestSDKObjectSizeClassBoundaries(t *testing.T) {
	for _, tc := range []struct {
		size uint64
		want string
	}{
		{0, "empty"}, {1, "le_256k"}, {256 * 1024, "le_256k"},
		{256*1024 + 1, "le_1m"}, {1024 * 1024, "le_1m"},
		{1024*1024 + 1, "le_4m"}, {4 * 1024 * 1024, "le_4m"},
		{4*1024*1024 + 1, "gt_4m"}, {^uint64(0), "gt_4m"},
	} {
		if got := objectSizeClass(tc.size); got != tc.want {
			t.Errorf("size=%d: got %s, want %s", tc.size, got, tc.want)
		}
	}
}
