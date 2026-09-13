/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package observability

import (
	"context"
	"os"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/jaeger"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// StartTracing installs the official OpenTelemetry SDK only when a Jaeger
// endpoint is configured. Libraries keep using the OTel API and remain no-op
// by default; the Monitor process owns exporter lifecycle and shutdown.
func StartTracing(ctx context.Context) (func(context.Context) error, error) {
	if strings.EqualFold(strings.TrimSpace(os.Getenv("OTEL_TRACES_EXPORTER")), "none") ||
		strings.TrimSpace(os.Getenv("OTEL_EXPORTER_JAEGER_ENDPOINT")) == "" {
		otel.SetTextMapPropagator(propagation.TraceContext{})
		return nil, nil
	}

	exporter, err := jaeger.New(jaeger.WithCollectorEndpoint())
	if err != nil {
		return nil, err
	}
	provider := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exporter))
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return provider.Shutdown, nil
}
