/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
#include "metrics.h"
#include "metric_handles.h"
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
#include "prometheus/exposer.h"
#include "prometheus/gauge.h"
#include "prometheus/histogram.h"
#include "prometheus/registry.h"

#include <spdk/bdev.h>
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
    set_spdk_bdev_name(nullptr);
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
      : exposer(std::make_unique<prometheus::Exposer>(bind_address))
      , registry(std::make_shared<prometheus::Registry>())
      , requests(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_requests_total")
          .Help("ChunkServer requests completed.")
          .Register(*registry))
      , duration(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_request_duration_seconds")
          .Help("ChunkServer request duration in seconds.")
          .Register(*registry))
      , stage_duration(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_stage_duration_seconds")
          .Help("ChunkServer request stage duration in seconds.")
          .Register(*registry))
      , object_stage_duration(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_object_stage_duration_seconds")
          .Help("Object stages by bounded payload-size class; includes queue and completion wait.")
          .Register(*registry))
      , raft_latency(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_raft_latency_seconds")
          .Help("Latency of the critical Raft replication and apply stages in seconds.")
          .Register(*registry))
      , bytes(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_bytes_total")
          .Help("Bytes handled by ChunkServer requests.")
          .Register(*registry))
      , transport_connections(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_transport_connections_total")
          .Help("Transport connection attempts and lifecycle events.")
          .Register(*registry))
      , transport_connect_duration(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_transport_connect_duration_seconds")
          .Help("Transport connection establishment duration in seconds.")
          .Register(*registry))
      , transport_pool_lookups(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_transport_pool_lookups_total")
          .Help("Transport connection-cache lookups.")
          .Register(*registry))
      , raft_queue_depth(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_queue_depth")
          .Help("Current aggregate queue depth across local Raft groups.")
          .Register(*registry))
      , raft_commit_lag(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_commit_lag")
          .Help("Maximum current-index minus commit-index across local Raft groups.")
          .Register(*registry))
      , raft_apply_lag(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_apply_lag")
          .Help("Maximum commit-index minus applied-index across local Raft groups.")
          .Register(*registry))
      , raft_pg_queue_depth(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_pg_queue_depth")
          .Help("Queue depth for each local Raft group.")
          .Register(*registry))
      , raft_pg_commit_lag(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_pg_commit_lag")
          .Help("Current-index minus commit-index for each local Raft group.")
          .Register(*registry))
      , raft_pg_apply_lag(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_pg_apply_lag")
          .Help("Commit-index minus applied-index for each local Raft group.")
          .Register(*registry))
      , raft_pg_role(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_pg_role")
          .Help("Current role of each local Raft group; exactly one state is 1.")
          .Register(*registry))
      , raft_batch_size(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_raft_flush_batch_entries")
          .Help("Number of log entries sent in each leader flush batch.")
          .Register(*registry))
      , raft_log_bytes(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_raft_log_bytes_total")
          .Help("Bytes appended to the local durable Raft log.")
          .Register(*registry))
      , raft_log_batch_bytes(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_raft_log_batch_bytes")
          .Help("Size of each local durable Raft log append batch in bytes.")
          .Register(*registry))
      , raft_leaders(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_groups")
          .Help("Local Raft groups by role.")
          .Register(*registry))
      , raft_leader_changes(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_raft_leader_changes_total")
          .Help("Raft role transitions observed by the ChunkServer.")
          .Register(*registry))
      , spdk_reactor_busy_ratio(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_spdk_reactor_busy_ratio")
          .Help("Busy ratio across managed SPDK data threads, using their latest sample deltas; not host CPU utilization.")
          .Register(*registry))
      , spdk_reactor_busy_tsc(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_spdk_reactor_busy_tsc")
          .Help("Latest aggregate SPDK reactor busy TSC counter.")
          .Register(*registry))
      , spdk_reactor_idle_tsc(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_spdk_reactor_idle_tsc")
          .Help("Latest aggregate SPDK reactor idle TSC counter.")
          .Register(*registry))
      , spdk_bdev_queue_depth(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_spdk_bdev_queue_depth")
          .Help("Latest SPDK bdev queue-depth sample.")
          .Register(*registry))
      , spdk_bdev_io_time_us(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_spdk_bdev_io_time_microseconds")
          .Help("Cumulative SPDK bdev I/O time in microseconds.")
          .Register(*registry))
      , immutable_prepare_copy_bytes(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_immutable_prepare_copy_bytes_total")
          .Help("Immutable Prepare payload bytes copied from protobuf into Runtime DMA memory.")
          .Register(*registry).Add({}))
      , immutable_prepare_copies(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_immutable_prepare_copies_total")
          .Help("Immutable Prepare payload copies into Runtime DMA memory.")
          .Register(*registry).Add({}))
      , rdma_shared_payload_mrs(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_rdma_shared_payload_mrs")
          .Help("Active RDMA registrations of shared Runtime payload regions.")
          .Register(*registry).Add({}))
      , dma_pool_capacity(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_dma_pool_capacity_bytes")
          .Help("Reserved Runtime DMA payload-pool capacity by Shard.")
          .Register(*registry))
      , dma_pool_free(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_dma_pool_free_bytes")
          .Help("Unallocated Runtime DMA payload-pool capacity by Shard.")
          .Register(*registry))
      , dma_pool_leased(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_dma_pool_leased_payload_bytes")
          .Help("Requested payload bytes held by live Runtime DMA leases.")
          .Register(*registry))
      , dma_pool_used(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_dma_pool_used_bytes")
          .Help("DMA payload-pool bytes currently in use by Shard.")
          .Register(*registry))
      , dma_pool_peak_used(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_dma_pool_peak_used_bytes")
          .Help("Peak DMA payload-pool bytes in use since OSD startup by Shard.")
          .Register(*registry))
      , dma_pool_allocation_failures(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_dma_pool_allocation_failures")
          .Help("Cumulative failed DMA payload-pool allocation attempts by Shard.")
          .Register(*registry)) {
        exposer->RegisterCollectable(registry);
    }

    std::unique_ptr<prometheus::Exposer> exposer;
    std::shared_ptr<prometheus::Registry> registry;
    prometheus::Family<prometheus::Counter>* requests;
    prometheus::Family<prometheus::Histogram>* duration;
    prometheus::Family<prometheus::Histogram>* stage_duration;
    prometheus::Family<prometheus::Histogram>* object_stage_duration;
    prometheus::Family<prometheus::Histogram>* raft_latency;
    prometheus::Family<prometheus::Counter>* bytes;
    prometheus::Family<prometheus::Counter>* transport_connections;
    prometheus::Family<prometheus::Histogram>* transport_connect_duration;
    prometheus::Family<prometheus::Counter>* transport_pool_lookups;
    prometheus::Family<prometheus::Gauge>* raft_queue_depth;
    prometheus::Family<prometheus::Gauge>* raft_commit_lag;
    prometheus::Family<prometheus::Gauge>* raft_apply_lag;
    prometheus::Family<prometheus::Gauge>* raft_pg_queue_depth;
    prometheus::Family<prometheus::Gauge>* raft_pg_commit_lag;
    prometheus::Family<prometheus::Gauge>* raft_pg_apply_lag;
    prometheus::Family<prometheus::Gauge>* raft_pg_role;
    prometheus::Family<prometheus::Histogram>* raft_batch_size;
    prometheus::Family<prometheus::Counter>* raft_log_bytes;
    prometheus::Family<prometheus::Histogram>* raft_log_batch_bytes;
    prometheus::Family<prometheus::Gauge>* raft_leaders;
    prometheus::Family<prometheus::Counter>* raft_leader_changes;
    prometheus::Family<prometheus::Gauge>* spdk_reactor_busy_ratio;
    prometheus::Family<prometheus::Gauge>* spdk_reactor_busy_tsc;
    prometheus::Family<prometheus::Gauge>* spdk_reactor_idle_tsc;
    prometheus::Family<prometheus::Gauge>* spdk_bdev_queue_depth;
    prometheus::Family<prometheus::Gauge>* spdk_bdev_io_time_us;
    prometheus::Counter* immutable_prepare_copy_bytes;
    prometheus::Counter* immutable_prepare_copies;
    prometheus::Gauge* rdma_shared_payload_mrs;
    prometheus::Family<prometheus::Gauge>* dma_pool_capacity;
    prometheus::Family<prometheus::Gauge>* dma_pool_free;
    prometheus::Family<prometheus::Gauge>* dma_pool_leased;
    prometheus::Family<prometheus::Gauge>* dma_pool_used;
    prometheus::Family<prometheus::Gauge>* dma_pool_peak_used;
    prometheus::Family<prometheus::Gauge>* dma_pool_allocation_failures;
    std::function<void()> dma_pool_sampler;

    using operation_key = std::tuple<std::string, bool>;
    using stage_key = std::tuple<std::string, std::string, bool>;
    using object_stage_key = std::tuple<std::string, std::string, std::string, bool>;
    metric_handles<operation_key, prometheus::Counter> request_handles;
    metric_handles<std::string, prometheus::Histogram> duration_handles;
    metric_handles<std::string, prometheus::Counter> byte_handles;
    metric_handles<stage_key, prometheus::Histogram> stage_handles;
    metric_handles<operation_key, prometheus::Histogram> raft_latency_handles;
    metric_handles<object_stage_key, prometheus::Histogram> object_stage_handles;
    metric_handles<uint32_t, prometheus::Gauge> dma_capacity_handles;
    metric_handles<uint32_t, prometheus::Gauge> dma_free_handles;
    metric_handles<uint32_t, prometheus::Gauge> dma_leased_handles;
    metric_handles<uint32_t, prometheus::Gauge> dma_used_handles;
    metric_handles<uint32_t, prometheus::Gauge> dma_peak_used_handles;
    metric_handles<uint32_t, prometheus::Gauge> dma_allocation_failure_handles;

    struct raft_snapshot {
        uint64_t entry_queue_depth{0};
        uint64_t append_queue_depth{0};
        uint64_t task_queue_depth{0};
        uint64_t commit_lag{0};
        uint64_t apply_lag{0};
        int state{0};
    };
    std::mutex raft_mutex;
    std::unordered_map<uint64_t, raft_snapshot> raft_snapshots;

    struct reactor_sample {
        uint64_t busy_tsc{0};
        uint64_t idle_tsc{0};
        uint64_t busy_delta{0};
        uint64_t idle_delta{0};
    };
    std::mutex spdk_mutex;
    std::unordered_map<uint64_t, reactor_sample> reactor_samples;
};

namespace {
std::atomic<Metrics*> global_metrics{nullptr};
std::mutex bdev_name_mutex;
std::string spdk_bdev_name;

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

const prometheus::Histogram::BucketBoundaries k_batch_buckets{
  1, 2, 4, 8, 16, 32, 64, 128,
};

const prometheus::Histogram::BucketBoundaries k_log_bytes_buckets{
  4 * 1024, 16 * 1024, 64 * 1024, 256 * 1024,
  1 * 1024 * 1024, 4 * 1024 * 1024, 16 * 1024 * 1024,
  64 * 1024 * 1024,
};

const char* transport_name(const char* transport) noexcept {
    return transport && transport[0] != '\0' ? transport : "unknown";
}

const char* raft_state_name(const int state) noexcept {
    switch (state) {
    case 1: return "follower";
    case 2: return "candidate";
    case 3: return "leader";
    default: return "unknown";
    }
}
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

        // Keep the generic stage metric for request-level debugging and also
        // expose the three Raft latency dimensions as a stable, low-cardinality
        // metric for dashboards and alerts.
        const char* raft_stage = nullptr;
        if (std::strcmp(stage, "appendentries_rpc") == 0) {
            raft_stage = "appendentries";
        } else if (std::strcmp(stage, "raft_commit") == 0) {
            raft_stage = "commit";
        } else if (std::strcmp(stage, "raft_apply") == 0) {
            raft_stage = "apply";
        }
        if (raft_stage) {
            _impl->raft_latency_handles.get(std::tuple{std::string_view(raft_stage), result != 0},
              [&]() -> auto& {
                return _impl->raft_latency->Add(
                  {{"stage", raft_stage}, {"result", result_name(result)}}, k_duration_buckets);
              }).Observe(static_cast<double>(elapsed_us) / 1'000'000.0);
        }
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
    if (!_impl) return;
    try {
        const auto result = success ? "ok" : "error";
        const auto name = transport_name(transport);
        _impl->transport_connections->Add({{"transport", name}, {"event", "connect"}, {"result", result}}).Increment();
        _impl->transport_connect_duration->Add({{"transport", name}, {"result", result}}, k_duration_buckets)
          .Observe(static_cast<double>(elapsed_us) / 1'000'000.0);
    } catch (...) {
    }
}

void Metrics::observe_transport_event(const char* transport, const char* event) noexcept {
    if (!_impl || !event) return;
    try {
        _impl->transport_connections->Add({{"transport", transport_name(transport)}, {"event", event}, {"result", "ok"}}).Increment();
    } catch (...) {
    }
}

void Metrics::observe_transport_pool_lookup(const char* transport, const bool hit) noexcept {
    if (!_impl) return;
    try {
        _impl->transport_pool_lookups->Add({{"transport", transport_name(transport)}, {"result", hit ? "hit" : "miss"}}).Increment();
    } catch (...) {
    }
}

void Metrics::observe_raft_snapshot(const uint64_t pool_id,
                                    const uint64_t pg_id,
                                    const uint64_t entry_queue_depth,
                                    const uint64_t append_queue_depth,
                                    const uint64_t task_queue_depth,
                                    const uint64_t commit_lag,
                                    const uint64_t apply_lag,
                                    const int state) noexcept {
    if (!_impl) return;
    try {
        std::lock_guard lock(_impl->raft_mutex);
        _impl->raft_snapshots[(pool_id << 32) ^ pg_id] = {
          entry_queue_depth, append_queue_depth, task_queue_depth, commit_lag, apply_lag, state};

        uint64_t entry = 0;
        uint64_t append = 0;
        uint64_t task = 0;
        uint64_t max_commit = 0;
        uint64_t max_apply = 0;
        std::unordered_map<int, uint64_t> role_counts;
        for (const auto& [_, snapshot] : _impl->raft_snapshots) {
            entry += snapshot.entry_queue_depth;
            append += snapshot.append_queue_depth;
            task += snapshot.task_queue_depth;
            max_commit = std::max(max_commit, snapshot.commit_lag);
            max_apply = std::max(max_apply, snapshot.apply_lag);
            role_counts[snapshot.state]++;
        }
        _impl->raft_queue_depth->Add({{"queue", "entry"}}).Set(static_cast<double>(entry));
        _impl->raft_queue_depth->Add({{"queue", "append"}}).Set(static_cast<double>(append));
        _impl->raft_queue_depth->Add({{"queue", "task"}}).Set(static_cast<double>(task));
        _impl->raft_commit_lag->Add({}).Set(static_cast<double>(max_commit));
        _impl->raft_apply_lag->Add({}).Set(static_cast<double>(max_apply));
        const auto pool = std::to_string(pool_id);
        const auto pg = std::to_string(pg_id);
        _impl->raft_pg_queue_depth->Add({{"pool_id", pool}, {"pg_id", pg}, {"queue", "task"}})
          .Set(static_cast<double>(task_queue_depth));
        _impl->raft_pg_queue_depth->Add({{"pool_id", pool}, {"pg_id", pg}, {"queue", "append"}})
          .Set(static_cast<double>(append_queue_depth));
        _impl->raft_pg_queue_depth->Add({{"pool_id", pool}, {"pg_id", pg}, {"queue", "entry"}})
          .Set(static_cast<double>(entry_queue_depth));
        _impl->raft_pg_commit_lag->Add({{"pool_id", pool}, {"pg_id", pg}})
          .Set(static_cast<double>(commit_lag));
        _impl->raft_pg_apply_lag->Add({{"pool_id", pool}, {"pg_id", pg}})
          .Set(static_cast<double>(apply_lag));
        for (const int role : {0, 1, 2, 3}) {
            _impl->raft_pg_role->Add(
              {{"pool_id", pool}, {"pg_id", pg}, {"state", raft_state_name(role)}})
              .Set(role == state ? 1.0 : 0.0);
        }
        for (const int role : {0, 1, 2, 3}) {
            _impl->raft_leaders->Add({{"state", raft_state_name(role)}})
              .Set(static_cast<double>(role_counts[role]));
        }
    } catch (...) {
    }
}

void Metrics::observe_raft_leader_change(const int state) noexcept {
    if (!_impl) return;
    try {
        _impl->raft_leader_changes->Add({{"state", raft_state_name(state)}}).Increment();
    } catch (...) {
    }
}

void Metrics::observe_raft_batch(const uint64_t pool_id,
                                 const uint64_t pg_id,
                                 const uint64_t entries) noexcept {
    if (!_impl) return;
    try {
        _impl->raft_batch_size->Add({{"pool_id", std::to_string(pool_id)},
                                     {"pg_id", std::to_string(pg_id)}},
                                    k_batch_buckets)
          .Observe(static_cast<double>(entries));
    } catch (...) {
    }
}

void Metrics::observe_raft_log_batch(const uint64_t bytes) noexcept {
    if (!_impl) return;
    try {
        _impl->raft_log_bytes->Add({}).Increment(static_cast<double>(bytes));
        _impl->raft_log_batch_bytes->Add({}, k_log_bytes_buckets)
          .Observe(static_cast<double>(bytes));
    } catch (...) {
    }
}

void Metrics::remove_raft_snapshot(const uint64_t pool_id, const uint64_t pg_id) noexcept {
    if (!_impl) return;
    try {
        std::lock_guard lock(_impl->raft_mutex);
        _impl->raft_snapshots.erase((pool_id << 32) ^ pg_id);
    } catch (...) {
    }
}

void Metrics::observe_spdk(const bool sample_bdev) noexcept {
    if (!_impl) return;
    try {
        if (sample_bdev && _impl->dma_pool_sampler) _impl->dma_pool_sampler();
        spdk_thread_stats stats{};
        if (spdk_thread_get_stats(&stats) != 0) return;
        auto* thread = spdk_get_thread();
        if (!thread) return;
        const auto thread_id = spdk_thread_get_id(thread);
        std::lock_guard lock(_impl->spdk_mutex);
        auto& previous = _impl->reactor_samples[thread_id];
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
        for (const auto& [_, sample] : _impl->reactor_samples) {
            total_busy += sample.busy_tsc;
            total_idle += sample.idle_tsc;
            busy_delta += sample.busy_delta;
            idle_delta += sample.idle_delta;
        }
        if (busy_delta + idle_delta != 0) {
            _impl->spdk_reactor_busy_ratio->Add({}).Set(
                static_cast<double>(busy_delta) / static_cast<double>(busy_delta + idle_delta));
        }
        _impl->spdk_reactor_busy_tsc->Add({}).Set(static_cast<double>(total_busy));
        _impl->spdk_reactor_idle_tsc->Add({}).Set(static_cast<double>(total_idle));

        if (!sample_bdev) return;
        std::string bdev_name_copy;
        {
            std::lock_guard bdev_lock(bdev_name_mutex);
            bdev_name_copy = spdk_bdev_name;
        }
        if (!bdev_name_copy.empty()) {
            auto* bdev = spdk_bdev_get_by_name(bdev_name_copy.c_str());
            if (bdev) {
                if (spdk_bdev_get_qd_sampling_period(bdev) == 0) {
                    spdk_bdev_set_qd_sampling_period(bdev, 1000);
                }
                const auto queue_depth = spdk_bdev_get_qd(bdev);
                if (queue_depth != std::numeric_limits<uint64_t>::max()) {
                    _impl->spdk_bdev_queue_depth->Add({}).Set(static_cast<double>(queue_depth));
                }
                _impl->spdk_bdev_io_time_us->Add({}).Set(static_cast<double>(spdk_bdev_get_io_time(bdev)));
            }
        }
    } catch (...) {
    }
}

void Metrics::observe_rdma_shared_payload_mrs(uint64_t count) noexcept {
    if (_impl) _impl->rdma_shared_payload_mrs->Set(static_cast<double>(count));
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
    if (!_impl) return;
    try {
        const auto label = std::to_string(shard);
        _impl->dma_capacity_handles.get(shard, [&]() -> auto& {
            return _impl->dma_pool_capacity->Add({{"shard", label}});
        }).Set(static_cast<double>(capacity_bytes));
        _impl->dma_free_handles.get(shard, [&]() -> auto& {
            return _impl->dma_pool_free->Add({{"shard", label}});
        }).Set(static_cast<double>(capacity_bytes - std::min(capacity_bytes, used_bytes)));
        _impl->dma_used_handles.get(shard, [&]() -> auto& {
            return _impl->dma_pool_used->Add({{"shard", label}});
        }).Set(static_cast<double>(used_bytes));
        _impl->dma_leased_handles.get(shard, [&]() -> auto& {
            return _impl->dma_pool_leased->Add({{"shard", label}});
        }).Set(static_cast<double>(leased_payload_bytes));
        _impl->dma_peak_used_handles.get(shard, [&]() -> auto& {
            return _impl->dma_pool_peak_used->Add({{"shard", label}});
        }).Set(static_cast<double>(peak_used_bytes));
        _impl->dma_allocation_failure_handles.get(shard, [&]() -> auto& {
            return _impl->dma_pool_allocation_failures->Add({{"shard", label}});
        }).Set(static_cast<double>(allocation_failures));
    } catch (...) {
    }
}

void Metrics::observe_immutable_prepare_copy(uint64_t bytes) noexcept {
    if (!_impl || !bytes) return;
    _impl->immutable_prepare_copy_bytes->Increment(static_cast<double>(bytes));
    _impl->immutable_prepare_copies->Increment();
}

void observe_immutable_prepare_copy(uint64_t bytes) noexcept {
    if (auto* metrics = global_metrics.load(std::memory_order_acquire))
        metrics->observe_immutable_prepare_copy(bytes);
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
    try {
        std::lock_guard lock(bdev_name_mutex);
        spdk_bdev_name = bdev_name ? bdev_name : "";
    } catch (...) {
    }
}

} // namespace observability
