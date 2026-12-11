/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <boost/property_tree/ptree_fwd.hpp>

struct spdk_poller;

namespace observability {

spdk_poller* start_spdk_metrics_poller(bool sample_bdev);
void stop_spdk_metrics_poller(spdk_poller*& poller);


// Bounded diagnostic labels, not Chunk IDs or exact payload lengths.
constexpr const char* object_size_class(uint64_t bytes) noexcept {
    if (bytes == 0) return "empty";
    if (bytes <= 256 * 1024) return "le_256k";
    if (bytes <= 1024 * 1024) return "le_1m";
    if (bytes <= 4 * 1024 * 1024) return "le_4m";
    return "gt_4m";
}

class Metrics {
public:
    static std::unique_ptr<Metrics> start(const boost::property_tree::ptree&, const char* bdev);
    void stop() noexcept;

    explicit Metrics(const std::string& bind_address);
    ~Metrics();

    Metrics(const Metrics&) = delete;
    Metrics& operator=(const Metrics&) = delete;

    void observe_request(const char* operation,
                         uint64_t elapsed_us,
                         uint64_t bytes,
                         int result) noexcept;

    void observe_stage(const char* operation,
                       const char* stage,
                       uint64_t elapsed_us,
                       int result) noexcept;

    void observe_transport_connect(const char* transport,
                                   uint64_t elapsed_us,
                                   bool success) noexcept;

    void observe_object_stage(const char* operation, const char* stage,
                              uint64_t bytes, uint64_t elapsed_us, int result) noexcept;


    void observe_transport_event(const char* transport,
                                 const char* event) noexcept;

    void observe_transport_pool_lookup(const char* transport,
                                       bool hit) noexcept;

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

    // Samples the current SPDK data thread. Only one thread samples the bdev.
    // SPDK owns the counters; this method only exports the latest deltas.
    void observe_spdk(bool sample_bdev = true) noexcept;
    void observe_immutable_prepare_copy(uint64_t bytes) noexcept;
    void observe_rdma_shared_payload_mrs(uint64_t count) noexcept;
    void set_dma_buffer_pool_sampler(std::function<void()> sampler);
    void observe_dma_buffer_pool(uint32_t shard, uint64_t capacity_bytes,
                                 uint64_t used_bytes, uint64_t peak_used_bytes,
                                 uint64_t allocation_failures, uint64_t leased_payload_bytes) noexcept;

private:
    struct Impl;
    std::unique_ptr<Impl> _impl;
};

// The data path is created after SPDK starts and is torn down asynchronously.
// A process-local pointer keeps instrumentation optional without threading a
// metrics object through every PG/Raft callback.
void observe_immutable_prepare_copy(uint64_t bytes) noexcept;
void set_global(Metrics* metrics) noexcept;
void observe_request(const char* operation,
                     uint64_t elapsed_us,
                     uint64_t bytes,
                     int result) noexcept;
void observe_stage(const char* operation,
                   const char* stage,
                   uint64_t elapsed_us,
                   int result) noexcept;
void observe_object_stage(const char* operation, const char* stage,
                          uint64_t bytes, uint64_t elapsed_us, int result) noexcept;

void observe_transport_connect(const char* transport,
                               uint64_t elapsed_us,
                               bool success) noexcept;
void observe_transport_event(const char* transport, const char* event) noexcept;
void observe_transport_pool_lookup(const char* transport, bool hit) noexcept;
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
void observe_spdk(bool sample_bdev = true) noexcept;

// Set once during OSD startup. The name is intentionally not a Prometheus
// label: bdev names are deployment data and must not create unbounded series.
void set_spdk_bdev_name(const char* bdev_name) noexcept;

} // namespace observability
