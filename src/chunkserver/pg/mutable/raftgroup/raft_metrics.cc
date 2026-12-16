// SPDX-License-Identifier: MulanPSL-2.0
#include "raft_metrics.h"
#include "runtime/observability/io_metrics.h"

#include <atomic>

#include <algorithm>
#include <cstring>
#include <string_view>
#include <prometheus/registry.h>

namespace observability {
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

const char* raft_state_name(const int state) noexcept {
    switch (state) {
    case 1: return "follower";
    case 2: return "candidate";
    case 3: return "leader";
    default: return "unknown";
    }
}

}  // namespace

raft_metrics::raft_metrics(prometheus::Registry& registry)
  : raft_latency(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_raft_latency_seconds")
          .Help("Latency of the critical Raft replication and apply stages in seconds.")
          .Register(registry))
  , raft_queue_depth(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_queue_depth")
          .Help("Current aggregate queue depth across local Raft groups.")
          .Register(registry))
  , raft_commit_lag(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_commit_lag")
          .Help("Maximum current-index minus commit-index across local Raft groups.")
          .Register(registry))
  , raft_apply_lag(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_apply_lag")
          .Help("Maximum commit-index minus applied-index across local Raft groups.")
          .Register(registry))
  , raft_pg_queue_depth(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_pg_queue_depth")
          .Help("Queue depth for each local Raft group.")
          .Register(registry))
  , raft_pg_commit_lag(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_pg_commit_lag")
          .Help("Current-index minus commit-index for each local Raft group.")
          .Register(registry))
  , raft_pg_apply_lag(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_pg_apply_lag")
          .Help("Commit-index minus applied-index for each local Raft group.")
          .Register(registry))
  , raft_pg_role(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_pg_role")
          .Help("Current role of each local Raft group; exactly one state is 1.")
          .Register(registry))
  , raft_batch_size(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_raft_flush_batch_entries")
          .Help("Number of log entries sent in each leader flush batch.")
          .Register(registry))
  , raft_log_bytes(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_raft_log_bytes_total")
          .Help("Bytes appended to the local durable Raft log.")
          .Register(registry))
  , raft_log_batch_bytes(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_raft_log_batch_bytes")
          .Help("Size of each local durable Raft log append batch in bytes.")
          .Register(registry))
  , raft_leaders(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_raft_groups")
          .Help("Local Raft groups by role.")
          .Register(registry))
  , raft_leader_changes(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_raft_leader_changes_total")
          .Help("Raft role transitions observed by the ChunkServer.")
          .Register(registry)) {}

void raft_metrics::observe_latency(const char* stage, uint64_t elapsed_us, int result) {
    const char* raft_stage = nullptr;
    if (std::strcmp(stage, "appendentries_rpc") == 0) {
        raft_stage = "appendentries";
    } else if (std::strcmp(stage, "raft_commit") == 0) {
        raft_stage = "commit";
    } else if (std::strcmp(stage, "raft_apply") == 0) {
        raft_stage = "apply";
    }
    if (raft_stage) {
        raft_latency_handles.get(std::tuple{std::string_view(raft_stage), result != 0},
          [&]() -> auto& {
            return raft_latency->Add(
              {{"stage", raft_stage}, {"result", (result == 0 ? "ok" : "error")}}, k_duration_buckets);
          }).Observe(static_cast<double>(elapsed_us) / 1'000'000.0);
    }
}

void raft_metrics::observe_raft_snapshot(const uint64_t pool_id,
                                    const uint64_t pg_id,
                                    const uint64_t entry_queue_depth,
                                    const uint64_t append_queue_depth,
                                    const uint64_t task_queue_depth,
                                    const uint64_t commit_lag,
                                    const uint64_t apply_lag,
                                    const int state) noexcept {
    try {
        std::lock_guard lock(raft_mutex);
        raft_snapshots[(pool_id << 32) ^ pg_id] = {
          entry_queue_depth, append_queue_depth, task_queue_depth, commit_lag, apply_lag, state};

        uint64_t entry = 0;
        uint64_t append = 0;
        uint64_t task = 0;
        uint64_t max_commit = 0;
        uint64_t max_apply = 0;
        std::unordered_map<int, uint64_t> role_counts;
        for (const auto& [_, snapshot] : raft_snapshots) {
            entry += snapshot.entry_queue_depth;
            append += snapshot.append_queue_depth;
            task += snapshot.task_queue_depth;
            max_commit = std::max(max_commit, snapshot.commit_lag);
            max_apply = std::max(max_apply, snapshot.apply_lag);
            role_counts[snapshot.state]++;
        }
        raft_queue_depth->Add({{"queue", "entry"}}).Set(static_cast<double>(entry));
        raft_queue_depth->Add({{"queue", "append"}}).Set(static_cast<double>(append));
        raft_queue_depth->Add({{"queue", "task"}}).Set(static_cast<double>(task));
        raft_commit_lag->Add({}).Set(static_cast<double>(max_commit));
        raft_apply_lag->Add({}).Set(static_cast<double>(max_apply));
        const auto pool = std::to_string(pool_id);
        const auto pg = std::to_string(pg_id);
        raft_pg_queue_depth->Add({{"pool_id", pool}, {"pg_id", pg}, {"queue", "task"}})
          .Set(static_cast<double>(task_queue_depth));
        raft_pg_queue_depth->Add({{"pool_id", pool}, {"pg_id", pg}, {"queue", "append"}})
          .Set(static_cast<double>(append_queue_depth));
        raft_pg_queue_depth->Add({{"pool_id", pool}, {"pg_id", pg}, {"queue", "entry"}})
          .Set(static_cast<double>(entry_queue_depth));
        raft_pg_commit_lag->Add({{"pool_id", pool}, {"pg_id", pg}})
          .Set(static_cast<double>(commit_lag));
        raft_pg_apply_lag->Add({{"pool_id", pool}, {"pg_id", pg}})
          .Set(static_cast<double>(apply_lag));
        for (const int role : {0, 1, 2, 3}) {
            raft_pg_role->Add(
              {{"pool_id", pool}, {"pg_id", pg}, {"state", raft_state_name(role)}})
              .Set(role == state ? 1.0 : 0.0);
        }
        for (const int role : {0, 1, 2, 3}) {
            raft_leaders->Add({{"state", raft_state_name(role)}})
              .Set(static_cast<double>(role_counts[role]));
        }
    } catch (...) {
    }
}

void raft_metrics::observe_raft_leader_change(const int state) noexcept {
    try {
        raft_leader_changes->Add({{"state", raft_state_name(state)}}).Increment();
    } catch (...) {
    }
}

void raft_metrics::observe_raft_batch(const uint64_t pool_id,
                                 const uint64_t pg_id,
                                 const uint64_t entries) noexcept {
    try {
        raft_batch_size->Add({{"pool_id", std::to_string(pool_id)},
                                     {"pg_id", std::to_string(pg_id)}},
                                    k_batch_buckets)
          .Observe(static_cast<double>(entries));
    } catch (...) {
    }
}

void raft_metrics::observe_raft_log_batch(const uint64_t bytes) noexcept {
    try {
        raft_log_bytes->Add({}).Increment(static_cast<double>(bytes));
        raft_log_batch_bytes->Add({}, k_log_bytes_buckets)
          .Observe(static_cast<double>(bytes));
    } catch (...) {
    }
}

void raft_metrics::remove_raft_snapshot(const uint64_t pool_id, const uint64_t pg_id) noexcept {
    try {
        std::lock_guard lock(raft_mutex);
        raft_snapshots.erase((pool_id << 32) ^ pg_id);
    } catch (...) {
    }
}


namespace {
std::atomic<raft_metrics*> active_metrics{nullptr};
}

void set_raft_metrics(raft_metrics* metrics) noexcept {
    active_metrics.store(metrics, std::memory_order_release);
}

void observe_raft_snapshot(const uint64_t pool_id,
                           const uint64_t pg_id,
                           const uint64_t entry_queue_depth,
                           const uint64_t append_queue_depth,
                           const uint64_t task_queue_depth,
                           const uint64_t commit_lag,
                           const uint64_t apply_lag,
                           const int state) noexcept {
    auto* metrics = active_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_raft_snapshot(pool_id, pg_id, entry_queue_depth, append_queue_depth,
                                                task_queue_depth, commit_lag, apply_lag, state);
}

void observe_raft_leader_change(const int state) noexcept {
    auto* metrics = active_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_raft_leader_change(state);
}

void observe_raft_batch(const uint64_t pool_id,
                        const uint64_t pg_id,
                        const uint64_t entries) noexcept {
    auto* metrics = active_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_raft_batch(pool_id, pg_id, entries);
}

void observe_raft_log_batch(const uint64_t bytes) noexcept {
    auto* metrics = active_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_raft_log_batch(bytes);
}

void remove_raft_snapshot(const uint64_t pool_id, const uint64_t pg_id) noexcept {
    auto* metrics = active_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->remove_raft_snapshot(pool_id, pg_id);
}

void observe_raft_stage(const char* operation, const char* stage, uint64_t elapsed_us, int result) noexcept {
    observe_stage(operation, stage, elapsed_us, result);
    if (auto* metrics = active_metrics.load(std::memory_order_acquire)) {
        try {
            metrics->observe_latency(stage, elapsed_us, result);
        } catch (...) {
            // Observations must never change the outcome of a Raft operation.
        }
    }
}


}  // namespace observability
