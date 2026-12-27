#pragma once
#include "pg/manager.h"
#include "runtime/core_sharded.h"
#include "runtime/simple_poller.h"
#include <boost/property_tree/ptree_fwd.hpp>
#include <deque>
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
    static uint32_t read_repair_interval_ms(const boost::property_tree::ptree&);
    pg_lifecycle(int node_id, std::shared_ptr<connect_cache> connections,
               int heartbeat_msec = 0, int lease_msec = 0, int election_msec = 0,
               std::vector<std::shared_ptr<runtime::memory::dma_buffer_pool>> payload_pools = {},
               uint32_t repair_interval_ms = pg::default_repair_interval_ms);
    ~pg_lifecycle();
    void start(utils::context *complete, std::shared_ptr<const pg_event_handlers> events);

    void stop(utils::complete_fun fun, void *arg);

    int create_partition(uint64_t pool_id, uint64_t pg_id, uint32_t core_index, std::vector<pg::osd_info_t>&& osds,
                         pm_complete&& cb_fn, void *arg, pg::storage_policy policy);
    int delete_partition(uint64_t pool_id, uint64_t pg_id, pm_complete&& cb_fn, void *arg);
    void recover(pg_recovery& recovery, utils::complete_fun done);
    int active_partition(uint64_t pool_id, uint64_t pg_id, pm_complete&& cb_fn, void *arg);
    void fence_immutable(uint64_t pool, uint64_t pg, uint32_t shard, uint64_t epoch, bool retire,
                        std::vector<int32_t> members, std::optional<pg::migration_grant>, pm_complete done);
    void stage_migration(uint64_t pool, uint64_t pg, uint32_t shard, std::vector<int32_t> sources,
                         pg::migration_grant, pg::storage_policy, bool activate, pm_complete done);
    void select_migrated(uint64_t pool, uint64_t pg, uint32_t shard, uint64_t epoch, std::vector<int32_t> members,
                         pg::storage_policy, pm_complete done);
    int refresh_pg_peer_endpoints(
      uint64_t pool_id,
      uint64_t pg_id,
      uint32_t shard_id,
      std::vector<pg::osd_info_t> osds,
      pm_complete&& cb_fn,
      void *arg,
      pg::storage_policy policy = pg::storage_policy::mutable_raft,
      uint64_t epoch = pg::fixed_placement_epoch);


    pg_manager& local(uint32_t shard) { return *_managers.at(shard); }
    std::vector<pg_manager::recovery_map> take_recovered_pgs();
    int change_pg_membership(uint64_t pool_id, uint64_t pg_id,
                             std::vector<pg::osd_info_t> new_osds, utils::context* complete);
private:
    using routed_shard = pg_manager::routed_shard;
    using pg_key = std::pair<uint64_t, uint64_t>;
    std::optional<routed_shard> find(pg_key key) const;
    struct recovery_shard;
    void load_partition(uint32_t shard, pg_key key, recovered_pg_partition partition, pm_complete done, void* arg);
    void finish_creation(pg_key key, bool existing, int rc);
    void require_owner() const;
    void post(std::function<void()> work);
    int poll_completions();

    spdk_thread* const _owner{spdk_get_thread()};
    utils::simple_poller _completion_poller{_owner};
    std::unique_ptr<mutable_runtime> _mutable;
    std::vector<std::unique_ptr<pg_manager>> _managers;
    std::vector<pg_manager::recovery_map> _recovered_pgs;
    struct route {
        routed_shard target;
        bool creating{};
        bool deleting{};
        bool quarantined{};
    };
    std::map<pg_key, route> _routes;
    uint64_t _next_generation{1};
    core_sharded& _shard;
    std::vector<uint32_t> _shard_cores;
    osd_state _state{osd_state::OSD_STARTING};
    int check_active() const;
    pm_complete track(pm_complete done, void* arg);
    void finish_lifecycle();
    void stop_shards();
    void complete_stop(int rc);
    size_t _lifecycle_operations{};
    std::optional<int> _stop_result;
    std::vector<std::function<void(int)>> _stop_waiters;
    std::mutex _delivery_mutex;
    std::deque<std::function<void()>> _deliveries;
};
