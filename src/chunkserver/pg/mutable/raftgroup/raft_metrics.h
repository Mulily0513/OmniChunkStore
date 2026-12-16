// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include "runtime/observability/metric_handles.h"

#include <cstdint>
#include <mutex>
#include <string>
#include <tuple>
#include <unordered_map>
#include <prometheus/counter.h>
#include <prometheus/gauge.h>
#include <prometheus/histogram.h>

namespace prometheus { class Registry; }

namespace observability {

class raft_metrics {
public:
    explicit raft_metrics(prometheus::Registry& registry);
    void observe_latency(const char* stage, uint64_t elapsed_us, int result);
    void observe_raft_snapshot(const uint64_t pool_id, const uint64_t pg_id, const uint64_t entry_queue_depth, const uint64_t append_queue_depth, const uint64_t task_queue_depth, const uint64_t commit_lag, const uint64_t apply_lag, const int state) noexcept;
    void observe_raft_leader_change(const int state) noexcept;
    void observe_raft_batch(const uint64_t pool_id, const uint64_t pg_id, const uint64_t entries) noexcept;
    void observe_raft_log_batch(const uint64_t bytes) noexcept;
    void remove_raft_snapshot(const uint64_t pool_id, const uint64_t pg_id) noexcept;

private:
    prometheus::Family<prometheus::Histogram>* raft_latency;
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
    metric_handles<std::tuple<std::string, bool>, prometheus::Histogram> raft_latency_handles;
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
};


void set_raft_metrics(raft_metrics* metrics) noexcept;
void observe_raft_snapshot(uint64_t pool_id,
                           uint64_t pg_id,
                           uint64_t entry_queue_depth,
                           uint64_t append_queue_depth,
                           uint64_t task_queue_depth,
                           uint64_t commit_lag,
                           uint64_t apply_lag,
                           int state) noexcept;
void observe_raft_leader_change(int state) noexcept;
void observe_raft_batch(uint64_t pool_id,
                        uint64_t pg_id,
                        uint64_t entries) noexcept;
void observe_raft_log_batch(uint64_t bytes) noexcept;
void remove_raft_snapshot(uint64_t pool_id, uint64_t pg_id) noexcept;
void observe_raft_stage(const char* operation, const char* stage, uint64_t elapsed_us, int result) noexcept;

}  // namespace observability
