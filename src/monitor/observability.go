/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package monitor

import (
	"context"
	"monitor/cluster"
	"monitor/config"
	"monitor/observability"
	"net"
	"strconv"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// startObservability binds process-scoped metrics before the first leadership term.
func startObservability(ctx context.Context, cfg *config.Config, metrics *observability.Metrics, current func() *cluster.Cluster) {
	shutdownTracing, traceErr := observability.StartTracing(ctx)
	if traceErr != nil {
		observability.Error(ctx, "failed to start Monitor OpenTelemetry exporter: ", traceErr)
	} else if shutdownTracing != nil {
		go func() {
			<-ctx.Done()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTracing(shutdownCtx); err != nil {
				observability.Error(context.Background(), "failed to shutdown Monitor OpenTelemetry exporter: ", err)
			}
		}()
	}
	otel.SetTextMapPropagator(propagation.TraceContext{})
	address := net.JoinHostPort(cfg.MetricsAddress, strconv.Itoa(cfg.PrometheusPort))
	_, err := observability.Start(ctx, address, metrics, cfg.ProfilingEnabled)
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
				state := current()
				if state == nil {
					metrics.SetClusterIO(0, 0, 0, 0)
					continue
				}
				readBytes, writeBytes, readIOPS, writeIOPS := state.ExportClusterStatus()
				metrics.SetClusterIO(readBytes, writeBytes, readIOPS, writeIOPS)
			}
		}
	}()
	observability.Info(ctx, "Monitor observability server started at ", address)
}
