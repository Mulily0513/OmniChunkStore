/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package server

import (
	"context"
	"monitor/config"
	"monitor/observability"
	osdmanager "monitor/osdmanager"
	"net"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

var (
	monitorMetrics = observability.NewMetrics()
	metricsOnce    sync.Once
)

// Metrics returns the Monitor's process-local registry owner. It is useful to
// tests and to future component-specific metric definitions without exposing
// Prometheus types from the server package.
func Metrics() *observability.Metrics {
	return monitorMetrics
}

// StartObservability starts metrics and optional pprof exactly once per
// Monitor process. It is called during process startup, not on leadership
// changes, so a new LeaderCallback cannot bind the port twice.
func StartObservability(ctx context.Context) {
	metricsOnce.Do(func() {
		shutdownTracing, traceErr := observability.StartTracing(ctx)
		if traceErr != nil {
			observability.Error(ctx, "failed to start Monitor OpenTelemetry exporter: ", traceErr)
		} else if shutdownTracing != nil {
			go func() {
				<-ctx.Done()
				if err := shutdownTracing(context.Background()); err != nil {
					observability.Error(context.Background(), "failed to shutdown Monitor OpenTelemetry exporter: ", err)
				}
			}()
		}
		otel.SetTextMapPropagator(propagation.TraceContext{})
		address := net.JoinHostPort(config.CONFIG.MetricsAddress, strconv.Itoa(config.CONFIG.PrometheusPort))
		_, err := observability.Start(ctx, address, monitorMetrics, config.CONFIG.ProfilingEnabled)
		if err != nil {
			observability.Error(ctx, "failed to start Monitor observability server: ", err)
			return
		}

		go func() {
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					readBytes, writeBytes, readIOPS, writeIOPS := osdmanager.ExportClusterStatus()
					monitorMetrics.SetClusterIO(readBytes, writeBytes, readIOPS, writeIOPS)
				}
			}
		}()
		observability.Info(ctx, "Monitor observability server started at ", address)
	})
}
