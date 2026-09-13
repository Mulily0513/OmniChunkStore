/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
#include "tracing.h"

#include <chrono>
#include <cstdlib>
#include <mutex>
#include <string_view>
#include <utility>

#include "opentelemetry/exporters/otlp/otlp_grpc_exporter_factory.h"
#include "opentelemetry/exporters/otlp/otlp_grpc_exporter_options.h"
#include "opentelemetry/sdk/resource/resource.h"
#include "opentelemetry/sdk/trace/batch_span_processor_factory.h"
#include "opentelemetry/sdk/trace/batch_span_processor_options.h"
#include "opentelemetry/sdk/trace/tracer_provider.h"
#include "opentelemetry/sdk/trace/tracer_provider_factory.h"
#include "opentelemetry/trace/propagation/http_trace_context.h"
#include "opentelemetry/trace/provider.h"
#include "opentelemetry/trace/span_startoptions.h"
#include "opentelemetry/trace/tracer_provider.h"

namespace observability::tracing {
namespace {

namespace trace = opentelemetry::trace;
namespace trace_sdk = opentelemetry::sdk::trace;
namespace otlp = opentelemetry::exporter::otlp;

std::mutex provider_mutex;
std::shared_ptr<trace_sdk::TracerProvider> provider;

class TraceCarrier final : public opentelemetry::context::propagation::TextMapCarrier {
public:
    explicit TraceCarrier(std::string traceparent)
      : _traceparent(std::move(traceparent)) {}

    opentelemetry::nostd::string_view Get(
      opentelemetry::nostd::string_view key) const noexcept override {
        if (key == opentelemetry::nostd::string_view("traceparent")) {
            return _traceparent;
        }
        return {};
    }

    void Set(opentelemetry::nostd::string_view,
             opentelemetry::nostd::string_view) noexcept override {}

private:
    std::string _traceparent;
};

const char* configured_endpoint() noexcept {
    const auto* endpoint = std::getenv("OTEL_EXPORTER_OTLP_ENDPOINT");
    return endpoint && endpoint[0] != '\0' ? endpoint : nullptr;
}

} // namespace

void initialize() noexcept {
    const auto* endpoint = configured_endpoint();
    if (!endpoint) {
        return;
    }

    try {
        std::lock_guard lock(provider_mutex);
        if (provider) {
            return;
        }

        otlp::OtlpGrpcExporterOptions options;
        options.endpoint = endpoint;
        options.use_ssl_credentials = false;

        auto exporter = otlp::OtlpGrpcExporterFactory::Create(options);
        trace_sdk::BatchSpanProcessorOptions processor_options;
        processor_options.schedule_delay_millis = std::chrono::milliseconds(1000);
        processor_options.max_queue_size = 4096;
        processor_options.max_export_batch_size = 512;
        auto processor = trace_sdk::BatchSpanProcessorFactory::Create(
          std::move(exporter), processor_options);

        auto resource = opentelemetry::sdk::resource::Resource::Create({
          {"service.name", "omnistore-chunkserver"},
        });
        provider = trace_sdk::TracerProviderFactory::Create(std::move(processor), resource);
        std::shared_ptr<trace::TracerProvider> api_provider = provider;
        trace::Provider::SetTracerProvider(api_provider);
    } catch (...) {
        // Tracing is diagnostic. A missing or unavailable collector must never
        // prevent the OSD from serving storage requests.
    }
}

void shutdown() noexcept {
    try {
        std::lock_guard lock(provider_mutex);
        if (provider) {
            provider->ForceFlush();
        }
        provider.reset();
        std::shared_ptr<trace::TracerProvider> none;
        trace::Provider::SetTracerProvider(none);
    } catch (...) {
    }
}

void Span::set_error(const int status) noexcept {
    if (_span && status != 0) {
        _span->SetStatus(trace::StatusCode::kError);
    }
}

void Span::end() noexcept {
    if (_span && !_ended) {
        _span->End();
        _ended = true;
    }
}

namespace {

Span start_span(const char* operation,
                const trace::SpanKind kind,
                const std::string& traceparent) {
    try {
        auto tracer = trace::Provider::GetTracerProvider()->GetTracer("omnistore/chunkserver");
        trace::StartSpanOptions options;
        options.kind = kind;
        if (!traceparent.empty()) {
            TraceCarrier carrier(traceparent);
            opentelemetry::context::Context parent;
            parent = trace::propagation::HttpTraceContext().Extract(carrier, parent);
            options.parent = parent;
        }
        return Span{tracer->StartSpan(
          operation ? operation : "omnistore.request",
          {{"omnistore.operation", operation ? operation : "unknown"}},
          options)};
    } catch (...) {
        return {};
    }
}

} // namespace

Span start_server_span(const char* operation, const std::string& traceparent) {
    return start_span(operation, trace::SpanKind::kServer, traceparent);
}

Span start_client_span(const char* operation) {
    return start_span(operation, trace::SpanKind::kClient, {});
}

} // namespace observability::tracing
