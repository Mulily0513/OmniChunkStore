/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package omnistore

import (
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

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

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather SDK metrics: %v", err)
	}
	want := map[string]bool{
		"omnistore_sdk_requests_total":           false,
		"omnistore_sdk_request_duration_seconds": false,
		"omnistore_sdk_stage_duration_seconds":   false,
		"omnistore_sdk_bytes_total":              false,
		"omnistore_sdk_retries_total":            false,
	}
	for _, family := range families {
		if _, ok := want[family.GetName()]; ok {
			want[family.GetName()] = true
		}
	}
	for name, found := range want {
		if !found {
			t.Errorf("metric family %q was not collected", name)
		}
	}
}
