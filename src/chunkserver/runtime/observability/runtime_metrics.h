// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include "metric_handles.h"

#include <cstdint>
#include <memory>
#include <mutex>
#include <span>
#include <unordered_map>
#include <prometheus/gauge.h>

namespace prometheus { class Registry; }

namespace runtime::memory { class dma_buffer_pool; }

namespace observability {
class runtime_metrics {
public:
    explicit runtime_metrics(prometheus::Registry& registry);
    void sample();
    void sample_dma_buffer_pools(
        std::span<const std::shared_ptr<runtime::memory::dma_buffer_pool>> pools) noexcept;

private:
    void observe_dma_buffer_pool(const uint32_t shard,
                                      const uint64_t capacity_bytes,
                                      const uint64_t used_bytes,
                                      const uint64_t peak_used_bytes,
                                      const uint64_t allocation_failures,
                                      const uint64_t leased_payload_bytes) noexcept;

    prometheus::Family<prometheus::Gauge>* spdk_reactor_busy_ratio;
    prometheus::Family<prometheus::Gauge>* spdk_reactor_busy_tsc;
    prometheus::Family<prometheus::Gauge>* spdk_reactor_idle_tsc;
    prometheus::Family<prometheus::Gauge>* dma_pool_capacity;
    prometheus::Family<prometheus::Gauge>* dma_pool_free;
    prometheus::Family<prometheus::Gauge>* dma_pool_leased;
    prometheus::Family<prometheus::Gauge>* dma_pool_used;
    prometheus::Family<prometheus::Gauge>* dma_pool_peak_used;
    prometheus::Family<prometheus::Gauge>* dma_pool_allocation_failures;
    metric_handles<uint32_t, prometheus::Gauge> dma_capacity_handles;
    metric_handles<uint32_t, prometheus::Gauge> dma_free_handles;
    metric_handles<uint32_t, prometheus::Gauge> dma_leased_handles;
    metric_handles<uint32_t, prometheus::Gauge> dma_used_handles;
    metric_handles<uint32_t, prometheus::Gauge> dma_peak_used_handles;
    metric_handles<uint32_t, prometheus::Gauge> dma_allocation_failure_handles;
    struct reactor_sample {
        uint64_t busy_tsc{0};
        uint64_t idle_tsc{0};
        uint64_t busy_delta{0};
        uint64_t idle_delta{0};
    };
    std::mutex spdk_mutex;
    std::unordered_map<uint64_t, reactor_sample> reactor_samples;
};
}  // namespace observability
