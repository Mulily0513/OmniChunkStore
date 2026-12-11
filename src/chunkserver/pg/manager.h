/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
#pragma once
#include "pg/events.h"
#include "pg/types.h"
#include "localstore/objectstore/object_store.h"
#include "transport/generated/chunkserver.pb.h"
#include "transport/generated/internal_osd.pb.h"
#include <array>
#include <atomic>
#include <variant>
#include "transport/generated/raft_msg.pb.h"
#include <boost/property_tree/ptree_fwd.hpp>
#include "runtime/core_sharded.h"
#include "runtime/memory/dma_buffer_pool.h"
#include "runtime/utils.h"
#include <functional>
#include <optional>
#include <mutex>
#include <map>
#include <memory>
#include <string>
#include <vector>
class connect_cache;
class pg_recovery;
class mutable_pg;
class mutable_runtime;
class raft_server_t;
namespace immutable { class pg; }
using pm_complete = std::function<void(void*, int)>;
class pg_manager : public std::enable_shared_from_this<pg_manager> {
public:
    struct timing {
        int heartbeat{};
        int lease{};
        int election{};
    };
    static timing read_timing(const boost::property_tree::ptree&);
    pg_manager(int node_id, std::shared_ptr<connect_cache> connections,
               int heartbeat_msec = 0, int lease_msec = 0, int election_msec = 0,
               std::vector<std::shared_ptr<runtime::memory::dma_buffer_pool>> payload_pools = {});
    ~pg_manager();
    void start(utils::context *complete, std::shared_ptr<const pg_event_handlers> events);

    void stop(utils::complete_fun fun, void *arg);

    int create_partition(uint64_t pool_id, uint64_t pg_id, uint32_t core_index, std::vector<pg::osd_info_t>&& osds,
                        int64_t revision_id, pm_complete&& cb_fn, void *arg, bool immutable = false, int32_t min_copy = 0);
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


    void load_pgs_map(std::map<uint64_t, std::vector<pg::pg_info_type>>& pools);
    int change_pg_membership(uint64_t pool_id, uint64_t pg_id,
                             std::vector<pg::osd_info_t> new_osds, utils::context* complete);
    using stat_complete = std::function<void(int, uint32_t)>;
    using list_entry = object_store::object_info;
    using list_complete = std::function<void(int, std::vector<list_entry>, bool)>;

    void stat(uint64_t pool, uint64_t pg, const std::string& name, stat_complete done);
    void list(uint64_t pool, uint64_t pg, const std::string& prefix, const std::string& marker,
              uint32_t limit, list_complete done);
    struct leader_location {
        int state;
        int32_t id{-1};
        uint32_t shard{};
        bool retry_missing_address{};
        bool immutable_decision_raft{};
    };
    void locate_leader(uint64_t pool_id, uint64_t pg_id,
                       std::function<void(leader_location)> done);
    bool contains(uint64_t pool_id, uint64_t pg_id);
    void process(const osd::immutable_replica_request*, osd::write_reply*, google::protobuf::Closure*);
    void process(std::unique_ptr<osd::write_request>, osd::write_reply*, google::protobuf::Closure*);
    void process(const osd::write_request*, osd::write_reply*, google::protobuf::Closure*);
    void process(const osd::put_request*, osd::write_reply*, google::protobuf::Closure*);
    void process(const osd::read_request*, osd::read_reply*, google::protobuf::Closure*,
                 google::protobuf::RpcController*);
    void process(const osd::delete_request*, osd::delete_reply*, google::protobuf::Closure*);
    void process(const osd::add_node_request*, osd::add_node_response*, google::protobuf::Closure*);
    void process(const osd::remove_node_request*, osd::remove_node_response*, google::protobuf::Closure*);
    void process(const osd::change_nodes_request*, osd::change_nodes_response*, google::protobuf::Closure*);
    void process(const msg_appendentries_t*, msg_appendentries_response_t*, google::protobuf::Closure*);
    void process(const msg_requestvote_t*, msg_requestvote_response_t*, google::protobuf::Closure*);
    void process(const snapshot_check_request*, snapshot_check_response*, google::protobuf::Closure*);
    void process(const installsnapshot_request*, installsnapshot_response*, google::protobuf::Closure*);
    void process(const timeout_now_request*, timeout_now_response*, google::protobuf::Closure*);
    void process(const heartbeat_request*, heartbeat_response*, google::protobuf::Closure*);
private:
    template<typename Request, typename Reply>
    void dispatch(const Request*, Reply*, google::protobuf::Closure*,
                  google::protobuf::RpcController* = nullptr);
    template<typename Request, typename Reply>
    void dispatch_peer(const Request*, Reply*, google::protobuf::Closure*);
    struct routed_shard {
        uint32_t shard{};
        uint64_t generation{};
        operator uint32_t() const noexcept { return shard; }
    };
    bool get_pg_shard(uint64_t pool, uint64_t pg, routed_shard& result);
    uint64_t generation(uint64_t pool, uint64_t pg) const;
    std::shared_ptr<mutable_pg> get_mutable_pg(routed_shard shard_id, uint64_t pool_id, uint64_t pg_id);
    std::shared_ptr<immutable::pg> get_immutable_pg(routed_shard shard_id, uint64_t pool_id, uint64_t pg_id);
    int add_pg_shard(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, int64_t revision_id);
    int remove_pg_shard(uint64_t pool_id, uint64_t pg_id);
    int reserve_pg_shard(uint64_t pool, uint64_t pg, uint32_t shard, int64_t revision, bool& existing);
    struct route;
    bool publish_route(uint64_t pool, uint64_t pg, const std::function<bool(route&)>&);

    struct recovery_shard;
    int load_partition(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id, struct spdk_blob* blob,
                        spdk_blob* decision_log, object_store::container objects, pm_complete&& func, void *arg);
    static void partition_op_done(void* arg);
    void load_pg(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id, struct spdk_blob* blob,
                        spdk_blob* decision_log, object_store::container objects, pm_complete cb_fn, void *arg);
    void create_pg(uint64_t pool_id, uint64_t pg_id, std::vector<pg::osd_info_t> osds, uint32_t shard_id,
                        int64_t revision_id, pm_complete cb_fn, void *arg, bool immutable = false, int32_t min_copy = 0);
    void delete_pg(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, pm_complete cb_fn, void *arg, bool& irreversible);
    void active_pg(uint64_t pool_id, uint64_t pg_id, routed_shard shard_id, pm_complete cb_fn, void *arg);

    void stop_instances(uint64_t shard_id, utils::complete_fun fun, void* arg);
    int osd_state_is_not_active();
    using instance = std::variant<std::monostate, std::shared_ptr<mutable_pg>, std::shared_ptr<immutable::pg>>;
    struct registry_entry {
        instance pg;
        bool deleting{};
        uint64_t generation{};
        bool resume_decision_bootstrap{};
        spdk_blob* bootstrap_log{};
    };
    instance* find_pg(routed_shard shard, uint64_t pool, uint64_t pg);
    std::shared_ptr<raft_server_t> find_peer_raft(routed_shard shard, uint64_t pool, uint64_t pg);
    std::unique_ptr<mutable_runtime> _mutable;
    std::shared_ptr<connect_cache> _connections;
    std::vector<std::shared_ptr<runtime::memory::dma_buffer_pool>> _payload_pools;
    using pg_key = std::pair<uint64_t, uint64_t>;
    std::vector<std::map<pg_key, registry_entry>> _instances;
    int _node_id;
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
    bool begin_lifecycle();
    void finish_lifecycle();
    void stop_shards(utils::complete_fun done, void* arg);
    void complete_stop(int rc);
    // Cold lifecycle operations only. Data and peer routing never take this mutex.
    std::mutex _lifecycle_mutex;
    size_t _lifecycle_operations{};
    std::optional<int> _stop_result;
    std::vector<std::function<void(int)>> _stop_waiters;
    std::shared_ptr<const pg_event_handlers> _events;
};
