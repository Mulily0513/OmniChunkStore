// SPDX-License-Identifier: MulanPSL-2.0
#include "transport_metrics.h"
#include "rdma/memory_pool.h"

#include <atomic>

#include <prometheus/registry.h>

namespace observability {
namespace {
const prometheus::Histogram::BucketBoundaries k_duration_buckets{
  0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0,
};

const char* transport_name(const char* transport) noexcept {
    return transport && transport[0] != '\0' ? transport : "unknown";
}

}  // namespace

transport_metrics::transport_metrics(prometheus::Registry& registry)
  : transport_connections(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_transport_connections_total")
          .Help("Transport connection attempts and lifecycle events.")
          .Register(registry))
  , transport_connect_duration(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_transport_connect_duration_seconds")
          .Help("Transport connection establishment duration in seconds.")
          .Register(registry))
  , transport_pool_lookups(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_transport_pool_lookups_total")
          .Help("Transport connection-cache lookups.")
          .Register(registry))
  , rdma_shared_payload_mrs(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_rdma_shared_payload_mrs")
          .Help("Active RDMA registrations of shared Runtime payload regions.")
          .Register(registry).Add({}))
  , rdma_zero_copy_reads(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_rdma_zero_copy_reads_total")
          .Help("Split RDMA read replies released by the peer.")
          .Register(registry).Add({}))
  , rdma_zero_copy_read_bytes(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_rdma_zero_copy_read_bytes_total")
          .Help("Logical DMA payload bytes in split RDMA read replies released by the peer.")
          .Register(registry).Add({})) {}

void transport_metrics::observe_transport_connect(const char* transport,
                                        const uint64_t elapsed_us,
                                        const bool success) noexcept {
    try {
        const auto result = success ? "ok" : "error";
        const auto name = transport_name(transport);
        transport_connections->Add({{"transport", name}, {"event", "connect"}, {"result", result}}).Increment();
        transport_connect_duration->Add({{"transport", name}, {"result", result}}, k_duration_buckets)
          .Observe(static_cast<double>(elapsed_us) / 1'000'000.0);
    } catch (...) {
    }
}

void transport_metrics::observe_transport_event(const char* transport, const char* event) noexcept {
    if (!event) return;
    try {
        transport_connections->Add({{"transport", transport_name(transport)}, {"event", event}, {"result", "ok"}}).Increment();
    } catch (...) {
    }
}

void transport_metrics::observe_transport_pool_lookup(const char* transport, const bool hit) noexcept {
    try {
        transport_pool_lookups->Add({{"transport", transport_name(transport)}, {"result", hit ? "hit" : "miss"}}).Increment();
    } catch (...) {
    }
}

void transport_metrics::observe_rdma_zero_copy_read(uint64_t bytes) noexcept {
    rdma_zero_copy_reads->Increment();
    rdma_zero_copy_read_bytes->Increment(static_cast<double>(bytes));
}

void transport_metrics::sample_rdma() noexcept {
    const auto count = msg::rdma::shared_payload_mr_count.load(std::memory_order_relaxed);
    rdma_shared_payload_mrs->Set(static_cast<double>(count));
}


namespace {
std::atomic<transport_metrics*> active_metrics{nullptr};
}

void set_transport_metrics(transport_metrics* metrics) noexcept {
    active_metrics.store(metrics, std::memory_order_release);
}

void observe_transport_connect(const char* transport, const uint64_t elapsed_us, const bool success) noexcept {
    auto* metrics = active_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_transport_connect(transport, elapsed_us, success);
}

void observe_transport_event(const char* transport, const char* event) noexcept {
    auto* metrics = active_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_transport_event(transport, event);
}

void observe_transport_pool_lookup(const char* transport, const bool hit) noexcept {
    auto* metrics = active_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_transport_pool_lookup(transport, hit);
}

void observe_rdma_zero_copy_read(uint64_t bytes) noexcept {
    auto* metrics = active_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_rdma_zero_copy_read(bytes);
}

}  // namespace observability
