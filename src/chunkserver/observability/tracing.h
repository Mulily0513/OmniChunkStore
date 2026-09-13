/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
#pragma once

#include <memory>
#include <string>
#include <utility>

#include "opentelemetry/nostd/shared_ptr.h"
#include "opentelemetry/trace/span.h"

namespace observability::tracing {

// OpenTelemetry is disabled by default when no OTLP endpoint is configured.
// The API then uses its official no-op provider, so the data path does not pay
// an exporter cost in deployments that have not enabled tracing.
void initialize() noexcept;
void shutdown() noexcept;

class Span final {
public:
    Span() noexcept = default;
    explicit Span(opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span> span) noexcept
      : _span(std::move(span)) {}

    Span(const Span&) = delete;
    Span& operator=(const Span&) = delete;
    Span(Span&& other) noexcept = default;
    Span& operator=(Span&& other) noexcept = default;

    ~Span() { end(); }

    void set_error(int status) noexcept;
    void end() noexcept;

private:
    opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span> _span{};
    bool _ended{false};
};

Span start_server_span(const char* operation, const std::string& traceparent = {});
Span start_client_span(const char* operation);

} // namespace observability::tracing
