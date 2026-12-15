/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
#include "chunkserver_metrics.h"
#include "runtime/observability/runtime_metrics.h"
#include "localstore/core/bdev_metrics.h"
#include "transport/transport_metrics.h"
#include "pg/mutable/raftgroup/raft_metrics.h"
#include "runtime/observability/metric_handles.h"
#include "runtime/observability/prometheus_exporter.h"
#include <boost/property_tree/ptree.hpp>
#include <spdk/log.h>

#include <atomic>
#include <algorithm>
#include <chrono>
#include <limits>
#include <mutex>
#include <unordered_map>
#include <string>
#include <cstring>
#include <string_view>
#include <tuple>

#include "prometheus/counter.h"
#include "prometheus/gauge.h"
#include "prometheus/histogram.h"
#include "prometheus/registry.h"

#include <spdk/thread.h>

namespace observability {

std::unique_ptr<Metrics> Metrics::start(const boost::property_tree::ptree& settings, const char* bdev) {
    try {
        const auto port = settings.get<uint16_t>("metrics_port", 0);
        if (!port) return nullptr;
        const auto address = settings.get<std::string>("metrics_address", "0.0.0.0");
        auto metrics = std::make_unique<Metrics>(address + ":" + std::to_string(port));
        set_global(metrics.get());
        set_spdk_bdev_name(bdev);
        return metrics;
    } catch (const std::exception& error) {
        SPDK_WARNLOG("Cannot start metrics: %s\n", error.what());
        return nullptr;
    }
}

void Metrics::stop() noexcept {
    set_global(nullptr);
}

spdk_poller* start_spdk_metrics_poller(bool sample_bdev) {
    const auto spdk_metrics_poller = [](void* arg) {
        observe_spdk(arg != nullptr);
        return static_cast<int>(SPDK_POLLER_IDLE);
    };
    return spdk_poller_register_named(
      spdk_metrics_poller, sample_bdev ? reinterpret_cast<void*>(1) : nullptr, 500'000, "spdk_metrics_poller");
}

void stop_spdk_metrics_poller(spdk_poller*& poller) {
    spdk_poller_unregister(&poller);
}


struct Metrics::Impl {
    explicit Impl(const std::string& bind_address)
      : exporter(bind_address)
      , raft(exporter.registry())
      , transport(exporter.registry())
      , device(exporter.registry())
      , execution(exporter.registry())
      , requests(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_requests_total")
          .Help("ChunkServer requests completed.")
          .Register(exporter.registry()))
      , duration(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_request_duration_seconds")
          .Help("ChunkServer request duration in seconds.")
          .Register(exporter.registry()))
      , stage_duration(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_stage_duration_seconds")
          .Help("ChunkServer request stage duration in seconds.")
          .Register(exporter.registry()))
      , object_stage_duration(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_object_stage_duration_seconds")
          .Help("Object stages by bounded payload-size class; includes queue and completion wait.")
          .Register(exporter.registry()))
      , bytes(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_bytes_total")
          .Help("Bytes handled by ChunkServer requests.")
          .Register(exporter.registry()))
 {
        exporter.start();
    }

    runtime::prometheus_exporter exporter;
    raft_metrics raft;
    transport_metrics transport;
    bdev_metrics device;
    runtime_metrics execution;
    prometheus::Family<prometheus::Counter>* requests;
    prometheus::Family<prometheus::Histogram>* duration;
    prometheus::Family<prometheus::Histogram>* stage_duration;
    prometheus::Family<prometheus::Histogram>* object_stage_duration;
    prometheus::Family<prometheus::Counter>* bytes;
    std::function<void()> dma_pool_sampler;

    using operation_key = std::tuple<std::string, bool>;
    using stage_key = std::tuple<std::string, std::string, bool>;
    using object_stage_key = std::tuple<std::string, std::string, std::string, bool>;
    metric_handles<operation_key, prometheus::Counter> request_handles;
    metric_handles<std::string, prometheus::Histogram> duration_handles;
    metric_handles<std::string, prometheus::Counter> byte_handles;
    metric_handles<stage_key, prometheus::Histogram> stage_handles;
    metric_handles<object_stage_key, prometheus::Histogram> object_stage_handles;


};

namespace {
std::atomic<Metrics*> global_metrics{nullptr};

const char* result_name(int result) noexcept {
    return result == 0 ? "ok" : "error";
}
} // namespace

Metrics::Metrics(const std::string& bind_address)
  : _impl(std::make_unique<Impl>(bind_address)) {}

Metrics::~Metrics() = default;

namespace {
const prometheus::Histogram::BucketBoundaries k_duration_buckets{
  0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0,
};


}

void Metrics::observe_request(const char* operation,
                              const uint64_t elapsed_us,
                              const uint64_t bytes,
                              const int result) noexcept {
    if (!_impl || !operation) {
        return;
    }
    try {
        const std::string_view operation_name(operation);
        _impl->request_handles.get(std::tuple{operation_name, result != 0}, [&]() -> auto& {
            return _impl->requests->Add({{"operation", operation}, {"result", result_name(result)}});
        }).Increment();
        _impl->duration_handles.get(operation_name, [&]() -> auto& {
            return _impl->duration->Add({{"operation", operation}}, k_duration_buckets);
        }).Observe(static_cast<double>(elapsed_us) / 1'000'000.0);
        if (bytes > 0) {
            _impl->byte_handles.get(operation_name, [&]() -> auto& {
                return _impl->bytes->Add({{"operation", operation}});
            }).Increment(static_cast<double>(bytes));
        }
    } catch (...) {
        // Metrics must never change the success or failure of a storage RPC.
    }
}

void Metrics::observe_stage(const char* operation,
                            const char* stage,
                            const uint64_t elapsed_us,
                            const int result) noexcept {
    if (!_impl || !operation || !stage) {
        return;
    }
    try {
        _impl->stage_handles.get(std::tuple{std::string_view(operation), std::string_view(stage), result != 0},
          [&]() -> auto& {
            return _impl->stage_duration->Add(
              {{"operation", operation}, {"stage", stage}, {"result", result_name(result)}},
              k_duration_buckets);
          }).Observe(static_cast<double>(elapsed_us) / 1'000'000.0);

        _impl->raft.observe_latency(stage, elapsed_us, result);
    } catch (...) {
        // Metrics must never change the success or failure of a storage RPC.
    }
}

void Metrics::observe_object_stage(const char* operation, const char* stage,
                                  uint64_t bytes, uint64_t elapsed_us, int result) noexcept {
    if (!_impl || !operation || !stage) return;
    const auto size = object_size_class(bytes);
    try {
        _impl->object_stage_handles.get(std::tuple{std::string_view(operation), std::string_view(stage),
            std::string_view(size), result != 0}, [&]() -> auto& {
            return _impl->object_stage_duration->Add(
              {{"operation", operation}, {"stage", stage}, {"size_class", size},
               {"result", result_name(result)}}, k_duration_buckets);
        }).Observe(static_cast<double>(elapsed_us) / 1'000'000.0);
    } catch (...) {
        // Observability must never alter storage success/failure.
    }
}

void Metrics::observe_transport_connect(const char* transport,
                                        const uint64_t elapsed_us,
                                        const bool success) noexcept {
    if (_impl) _impl->transport.observe_transport_connect(transport, elapsed_us, success);
}

void Metrics::observe_transport_event(const char* transport, const char* event) noexcept {
    if (_impl) _impl->transport.observe_transport_event(transport, event);
}

void Metrics::observe_transport_pool_lookup(const char* transport, const bool hit) noexcept {
    if (_impl) _impl->transport.observe_transport_pool_lookup(transport, hit);
}

void Metrics::observe_raft_snapshot(const uint64_t pool_id,
                                    const uint64_t pg_id,
                                    const uint64_t entry_queue_depth,
                                    const uint64_t append_queue_depth,
                                    const uint64_t task_queue_depth,
                                    const uint64_t commit_lag,
                                    const uint64_t apply_lag,
                                    const int state) noexcept {
    if (_impl) _impl->raft.observe_raft_snapshot(pool_id, pg_id, entry_queue_depth, append_queue_depth, task_queue_depth, commit_lag, apply_lag, state);
}

void Metrics::observe_raft_leader_change(const int state) noexcept {
    if (_impl) _impl->raft.observe_raft_leader_change(state);
}

void Metrics::observe_raft_batch(const uint64_t pool_id,
                                 const uint64_t pg_id,
                                 const uint64_t entries) noexcept {
    if (_impl) _impl->raft.observe_raft_batch(pool_id, pg_id, entries);
}

void Metrics::observe_raft_log_batch(const uint64_t bytes) noexcept {
    if (_impl) _impl->raft.observe_raft_log_batch(bytes);
}

void Metrics::remove_raft_snapshot(const uint64_t pool_id, const uint64_t pg_id) noexcept {
    if (_impl) _impl->raft.remove_raft_snapshot(pool_id, pg_id);
}

void Metrics::observe_spdk(const bool sample_bdev) noexcept {
    if (!_impl) return;
    try {
        if (sample_bdev && _impl->dma_pool_sampler) _impl->dma_pool_sampler();
        _impl->execution.sample();
        if (!sample_bdev) return;
        _impl->device.sample();
    } catch (...) {
    }
}

void Metrics::observe_rdma_shared_payload_mrs(uint64_t count) noexcept {
    if (_impl) _impl->transport.observe_rdma_shared_payload_mrs(count);
}

void Metrics::set_dma_buffer_pool_sampler(std::function<void()> sampler) {
    if (_impl) _impl->dma_pool_sampler = std::move(sampler);
}

void Metrics::observe_dma_buffer_pool(const uint32_t shard,
                                      const uint64_t capacity_bytes,
                                      const uint64_t used_bytes,
                                      const uint64_t peak_used_bytes,
                                      const uint64_t allocation_failures,
                                      const uint64_t leased_payload_bytes) noexcept {
    if (_impl) _impl->execution.observe_dma_buffer_pool(shard, capacity_bytes, used_bytes,
      peak_used_bytes, allocation_failures, leased_payload_bytes);
}

void Metrics::set_bdev_name(const char* name) noexcept {
    if (_impl) _impl->device.set_name(name);
}

void set_global(Metrics* metrics) noexcept {
    global_metrics.store(metrics, std::memory_order_release);
}

void observe_request(const char* operation,
                     const uint64_t elapsed_us,
                     const uint64_t bytes,
                     const int result) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) {
        metrics->observe_request(operation, elapsed_us, bytes, result);
    }
}

void observe_stage(const char* operation,
                   const char* stage,
                   const uint64_t elapsed_us,
                   const int result) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) {
        metrics->observe_stage(operation, stage, elapsed_us, result);
    }
}

void observe_object_stage(const char* operation, const char* stage,
                          uint64_t bytes, uint64_t elapsed_us, int result) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_object_stage(operation, stage, bytes, elapsed_us, result);
}

void observe_transport_connect(const char* transport, const uint64_t elapsed_us, const bool success) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_transport_connect(transport, elapsed_us, success);
}

void observe_transport_event(const char* transport, const char* event) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_transport_event(transport, event);
}

void observe_transport_pool_lookup(const char* transport, const bool hit) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_transport_pool_lookup(transport, hit);
}

void observe_raft_snapshot(const uint64_t pool_id,
                           const uint64_t pg_id,
                           const uint64_t entry_queue_depth,
                           const uint64_t append_queue_depth,
                           const uint64_t task_queue_depth,
                           const uint64_t commit_lag,
                           const uint64_t apply_lag,
                           const int state) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_raft_snapshot(pool_id, pg_id, entry_queue_depth, append_queue_depth,
                                                task_queue_depth, commit_lag, apply_lag, state);
}

void observe_raft_leader_change(const int state) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_raft_leader_change(state);
}

void observe_raft_batch(const uint64_t pool_id,
                        const uint64_t pg_id,
                        const uint64_t entries) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_raft_batch(pool_id, pg_id, entries);
}

void observe_raft_log_batch(const uint64_t bytes) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_raft_log_batch(bytes);
}

void remove_raft_snapshot(const uint64_t pool_id, const uint64_t pg_id) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->remove_raft_snapshot(pool_id, pg_id);
}

void observe_spdk(const bool sample_bdev) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_spdk(sample_bdev);
}

void set_spdk_bdev_name(const char* bdev_name) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->set_bdev_name(bdev_name);
}

} // namespace observability
