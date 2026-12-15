/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
#include "tracing.h"

#include <atomic>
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
#include "opentelemetry/sdk/trace/samplers/always_off_factory.h"
#include "opentelemetry/sdk/trace/samplers/always_on_factory.h"
#include "opentelemetry/sdk/trace/samplers/parent_factory.h"
#include "opentelemetry/sdk/trace/samplers/trace_id_ratio_factory.h"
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

std::atomic<bool> tracing_enabled{false};
std::mutex provider_mutex;
std::shared_ptr<trace_sdk::TracerProvider> provider;

class TraceCarrier final : public opentelemetry::context::propagation::TextMapCarrier {
public:
    explicit TraceCarrier(std::string_view traceparent)
      : _traceparent(traceparent) {}

    opentelemetry::nostd::string_view Get(
      opentelemetry::nostd::string_view key) const noexcept override {
        if (key == opentelemetry::nostd::string_view("traceparent")) {
            return {_traceparent.data(), _traceparent.size()};
        }
        return {};
    }

    void Set(opentelemetry::nostd::string_view,
             opentelemetry::nostd::string_view) noexcept override {}

private:
    std::string_view _traceparent;
};

const char* configured_endpoint() noexcept {
    const auto* endpoint = std::getenv("OTEL_EXPORTER_OTLP_ENDPOINT");
    return endpoint && endpoint[0] != '\0' ? endpoint : nullptr;
}

std::unique_ptr<trace_sdk::Sampler> configured_sampler() {
    const auto* configured = std::getenv("OTEL_TRACES_SAMPLER");
    const std::string_view name = configured ? configured : "";
    if (name == "always_off") {
        return trace_sdk::AlwaysOffSamplerFactory::Create();
    }
    if (name == "traceidratio" || name == "parentbased_traceidratio") {
        const auto* argument = std::getenv("OTEL_TRACES_SAMPLER_ARG");
        char* end = nullptr;
        const auto ratio = argument ? std::strtod(argument, &end) : 1.0;
        if ((!argument || (end != argument && *end == '\0')) && ratio >= 0 && ratio <= 1) {
            auto sampler = trace_sdk::TraceIdRatioBasedSamplerFactory::Create(ratio);
            if (name == "parentbased_traceidratio") {
                return trace_sdk::ParentBasedSamplerFactory::Create(std::move(sampler));
            }
            return sampler;
        }
    }
    return trace_sdk::AlwaysOnSamplerFactory::Create();
}

} // namespace

void initialize() noexcept {
    const auto* endpoint = configured_endpoint();
    const auto* exporter_type = std::getenv("OTEL_TRACES_EXPORTER");
    if (!endpoint || (exporter_type && std::string_view(exporter_type) == "none")) {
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
        provider = trace_sdk::TracerProviderFactory::Create(std::move(processor), resource,
                                                           configured_sampler());
        std::shared_ptr<trace::TracerProvider> api_provider = provider;
        trace::Provider::SetTracerProvider(api_provider);
        tracing_enabled.store(true, std::memory_order_release);
    } catch (...) {
        // Tracing is diagnostic. A missing or unavailable collector must never
        // prevent the OSD from serving storage requests.
    }
}

void shutdown() noexcept {
    try {
        std::lock_guard lock(provider_mutex);
        tracing_enabled.store(false, std::memory_order_release);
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
    if (!tracing_enabled.load(std::memory_order_acquire)) return {};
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
