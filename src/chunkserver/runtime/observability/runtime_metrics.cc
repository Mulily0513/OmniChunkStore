// SPDX-License-Identifier: MulanPSL-2.0
#include "runtime_metrics.h"
#include "runtime/memory/dma_buffer_pool.h"

#include <algorithm>
#include <prometheus/registry.h>
#include <spdk/thread.h>

namespace observability {

runtime_metrics::runtime_metrics(prometheus::Registry& registry)
  : spdk_reactor_busy_ratio(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_spdk_reactor_busy_ratio")
          .Help("Busy ratio across managed SPDK data threads, using their latest sample deltas; not host CPU utilization.")
          .Register(registry))
  , spdk_reactor_busy_tsc(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_spdk_reactor_busy_tsc")
          .Help("Latest aggregate SPDK reactor busy TSC counter.")
          .Register(registry))
  , spdk_reactor_idle_tsc(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_spdk_reactor_idle_tsc")
          .Help("Latest aggregate SPDK reactor idle TSC counter.")
          .Register(registry))
  , dma_pool_capacity(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_dma_pool_capacity_bytes")
          .Help("Reserved Runtime DMA payload-pool capacity by Shard.")
          .Register(registry))
  , dma_pool_free(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_dma_pool_free_bytes")
          .Help("Unallocated Runtime DMA payload-pool capacity by Shard.")
          .Register(registry))
  , dma_pool_leased(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_dma_pool_leased_payload_bytes")
          .Help("Requested payload bytes held by live Runtime DMA leases.")
          .Register(registry))
  , dma_pool_used(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_dma_pool_used_bytes")
          .Help("DMA payload-pool bytes currently in use by Shard.")
          .Register(registry))
  , dma_pool_peak_used(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_dma_pool_peak_used_bytes")
          .Help("Peak DMA payload-pool bytes in use since OSD startup by Shard.")
          .Register(registry))
  , dma_pool_allocation_failures(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_dma_pool_allocation_failures")
          .Help("Cumulative failed DMA payload-pool allocation attempts by Shard.")
          .Register(registry)) {}

void runtime_metrics::sample() {
    spdk_thread_stats stats{};
    if (spdk_thread_get_stats(&stats) != 0) return;
    auto* thread = spdk_get_thread();
    if (!thread) return;
    const auto thread_id = spdk_thread_get_id(thread);
    std::lock_guard lock(spdk_mutex);
    auto& previous = reactor_samples[thread_id];
    if (stats.busy_tsc >= previous.busy_tsc && stats.idle_tsc >= previous.idle_tsc) {
        previous.busy_delta = stats.busy_tsc - previous.busy_tsc;
        previous.idle_delta = stats.idle_tsc - previous.idle_tsc;
    } else {
        previous.busy_delta = previous.idle_delta = 0;
    }
    previous.busy_tsc = stats.busy_tsc;
    previous.idle_tsc = stats.idle_tsc;

    uint64_t total_busy = 0;
    uint64_t total_idle = 0;
    uint64_t busy_delta = 0;
    uint64_t idle_delta = 0;
    for (const auto& [_, sample] : reactor_samples) {
        total_busy += sample.busy_tsc;
        total_idle += sample.idle_tsc;
        busy_delta += sample.busy_delta;
        idle_delta += sample.idle_delta;
    }
    if (busy_delta + idle_delta != 0) {
        spdk_reactor_busy_ratio->Add({}).Set(
            static_cast<double>(busy_delta) / static_cast<double>(busy_delta + idle_delta));
    }
    spdk_reactor_busy_tsc->Add({}).Set(static_cast<double>(total_busy));
    spdk_reactor_idle_tsc->Add({}).Set(static_cast<double>(total_idle));
}

void runtime_metrics::sample_dma_buffer_pools(
    std::span<const std::shared_ptr<runtime::memory::dma_buffer_pool>> pools) noexcept {
    for (uint32_t shard = 0; shard < pools.size(); ++shard) {
        const auto stats = pools[shard]->stats();
        observe_dma_buffer_pool(shard, stats.capacity_bytes, stats.used_bytes, stats.peak_used_bytes,
                                stats.allocations_failed, stats.leased_payload_bytes);
    }
}

void runtime_metrics::observe_dma_buffer_pool(const uint32_t shard,
                                      const uint64_t capacity_bytes,
                                      const uint64_t used_bytes,
                                      const uint64_t peak_used_bytes,
                                      const uint64_t allocation_failures,
                                      const uint64_t leased_payload_bytes) noexcept {
    try {
        const auto label = std::to_string(shard);
        dma_capacity_handles.get(shard, [&]() -> auto& {
            return dma_pool_capacity->Add({{"shard", label}});
        }).Set(static_cast<double>(capacity_bytes));
        dma_free_handles.get(shard, [&]() -> auto& {
            return dma_pool_free->Add({{"shard", label}});
        }).Set(static_cast<double>(capacity_bytes - std::min(capacity_bytes, used_bytes)));
        dma_used_handles.get(shard, [&]() -> auto& {
            return dma_pool_used->Add({{"shard", label}});
        }).Set(static_cast<double>(used_bytes));
        dma_leased_handles.get(shard, [&]() -> auto& {
            return dma_pool_leased->Add({{"shard", label}});
        }).Set(static_cast<double>(leased_payload_bytes));
        dma_peak_used_handles.get(shard, [&]() -> auto& {
            return dma_pool_peak_used->Add({{"shard", label}});
        }).Set(static_cast<double>(peak_used_bytes));
        dma_allocation_failure_handles.get(shard, [&]() -> auto& {
            return dma_pool_allocation_failures->Add({{"shard", label}});
        }).Set(static_cast<double>(allocation_failures));
    } catch (...) {
    }
}

}  // namespace observability
