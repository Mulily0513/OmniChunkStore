#pragma once
#include "pg/manager.h"
#include "runtime/core_sharded.h"
#include <array>
#include <atomic>
#include <boost/property_tree/ptree_fwd.hpp>
#include <mutex>

class pg_recovery;
class connect_cache;

class pg_lifecycle : public std::enable_shared_from_this<pg_lifecycle> {
public:
    struct timing {
        int heartbeat{};
        int lease{};
        int election{};
    };
    static timing read_timing(const boost::property_tree::ptree&);
    pg_lifecycle(int node_id, std::shared_ptr<connect_cache> connections,
               int heartbeat_msec = 0, int lease_msec = 0, int election_msec = 0,
               std::vector<std::shared_ptr<runtime::memory::dma_buffer_pool>> payload_pools = {});
    ~pg_lifecycle();
    void start(utils::context *complete, std::shared_ptr<const pg_event_handlers> events);

    void stop(utils::complete_fun fun, void *arg);

    int create_partition(uint64_t pool_id, uint64_t pg_id, uint32_t core_index, std::vector<pg::osd_info_t>&& osds,
                        int64_t revision_id, pm_complete&& cb_fn, void *arg, bool immutable = false);
    int delete_partition(uint64_t pool_id, uint64_t pg_id, pm_complete&& cb_fn, void *arg);
    void recover(pg_recovery& recovery, utils::complete_fun done);
    int active_partition(uint64_t pool_id, uint64_t pg_id, pm_complete&& cb_fn, void *arg);
    int refresh_pg_peer_endpoints(
      uint64_t pool_id,
      uint64_t pg_id,
      uint32_t shard_id,
      std::vector<pg::osd_info_t> osds,
      pm_complete&& cb_fn,
      void *arg);


    pg_manager& local(uint32_t shard) { return *_managers.at(shard); }
    std::vector<pg_manager::recovery_map> take_recovered_pgs() { return std::move(_recovered_pgs); }
    int change_pg_membership(uint64_t pool_id, uint64_t pg_id,
                             std::vector<pg::osd_info_t> new_osds, utils::context* complete);
private:
    using routed_shard = pg_manager::routed_shard;
    bool get_pg_shard(uint64_t pool, uint64_t pg, routed_shard& result);
    uint64_t generation(uint64_t pool, uint64_t pg) const;
    int add_pg_shard(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, int64_t revision_id);
    int remove_pg_shard(uint64_t pool_id, uint64_t pg_id);
    int reserve_pg_shard(uint64_t pool, uint64_t pg, uint32_t shard, int64_t revision, bool& existing);
    struct route;
    bool publish_route(uint64_t pool, uint64_t pg, const std::function<bool(route&)>&);

    struct recovery_shard;
    using recovered_partition = recovered_pg_partition;
    int load_partition(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id, recovered_partition partition, pm_complete&& func, void *arg);
    static void partition_op_done(void* arg);
    using pg_key = std::pair<uint64_t, uint64_t>;
    std::unique_ptr<mutable_runtime> _mutable;
    std::vector<std::unique_ptr<pg_manager>> _managers;
    std::vector<pg_manager::recovery_map> _recovered_pgs;
    struct route {
        std::optional<shard_revision> location;
        bool creating{};
        bool deleting{};
        bool quarantined{};
        uint64_t generation{};
    };
    using route_bucket = std::map<pg_key, route>;
    // Readers pin one bucket snapshot and never touch a mutating std::map.
    static constexpr size_t route_buckets = 64;
    static size_t bucket_index(uint64_t pool, uint64_t pg) { return (pool * 31 + pg) % route_buckets; }
    std::array<std::shared_ptr<const route_bucket>, route_buckets> _routes{};
    std::atomic<uint64_t> _next_generation{1};
    core_sharded& _shard;
    std::vector<uint32_t> _shard_cores;
    std::atomic<osd_state> _state{osd_state::OSD_STARTING};
    int osd_state_is_not_active();
    bool begin_lifecycle();
    void finish_lifecycle();
    void stop_shards(utils::complete_fun done, void* arg);
    void complete_stop(int rc);
    // Cold lifecycle operations only. Data and peer routing never take this mutex.
    std::mutex _lifecycle_mutex;
    size_t _lifecycle_operations{};
    std::optional<int> _stop_result;
    std::vector<std::function<void(int)>> _stop_waiters;
};
