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
#include "transport/generated/chunkserver.pb.h"
#include "transport/generated/internal_osd.pb.h"
#include <variant>
#include "transport/generated/raft_msg.pb.h"
#include "runtime/utils.h"
#include "runtime/simple_poller.h"
#include <functional>
#include <chrono>
#include <optional>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <vector>
namespace runtime::memory { class dma_buffer_pool; }

struct spdk_thread;
struct recovered_pg_partition;
class pg_lifecycle;
class mutable_pg;
class mutable_runtime;
class raft_server_t;
class connect_cache;
namespace immutable { class pg; namespace migration { class transfer; } }
using pm_complete = std::function<void(void*, int)>;
class pg_manager {
public:
    pg_manager(uint32_t shard, spdk_thread* owner, int node, mutable_runtime& runtime,
               std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool, std::shared_ptr<connect_cache>,
               uint32_t repair_interval_ms);
    ~pg_manager();
    using recovery_map = std::map<uint64_t, std::vector<pg::pg_info_type>>;
    using stat_complete = std::function<void(int, uint32_t)>;
    using list_entry = pg::object_list_entry;
    using list_complete = std::function<void(int, std::vector<list_entry>, bool)>;

    void stat(uint64_t pool, uint64_t pg, const std::string& name, stat_complete done);
    void lookup_leader(uint64_t pool, uint64_t pg, osd::lookup_leader_reply&);
    void list(uint64_t pool, uint64_t pg, const std::string& prefix, const std::string& marker,
              uint32_t limit, list_complete done);
    void process(const osd::native_chunk_request*, osd::native_chunk_reply*, google::protobuf::Closure*,
                 google::protobuf::RpcController*);
    void process(const osd::migration_read_request*, osd::migration_read_reply*, google::protobuf::Closure*);
    void process(std::unique_ptr<osd::write_request>, osd::write_reply*, google::protobuf::Closure*);
    void process(const osd::write_request*, osd::write_reply*, google::protobuf::Closure*);
    void process(const osd::read_request*, osd::read_reply*, google::protobuf::Closure*,
                 google::protobuf::RpcController*);
    void process(const osd::delete_request*, osd::delete_reply*, google::protobuf::Closure*);
    void process(const msg_appendentries_t*, msg_appendentries_response_t*, google::protobuf::Closure*);
    void process(const msg_requestvote_t*, msg_requestvote_response_t*, google::protobuf::Closure*);
    void process(const snapshot_check_request*, snapshot_check_response*, google::protobuf::Closure*);
    void process(const installsnapshot_request*, installsnapshot_response*, google::protobuf::Closure*);
    void process(const timeout_now_request*, timeout_now_response*, google::protobuf::Closure*);
    void process(const heartbeat_request*, heartbeat_response*, google::protobuf::Closure*);
private:
    friend class pg_lifecycle;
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
    std::shared_ptr<mutable_pg> get_mutable_pg(routed_shard shard_id, uint64_t pool_id, uint64_t pg_id);
    std::shared_ptr<immutable::pg> get_immutable_pg(routed_shard shard_id, uint64_t pool_id, uint64_t pg_id);
    void load_pg(uint64_t pool, uint64_t pg, uint64_t generation, recovered_pg_partition, pm_complete, void*);
    int load_staging(uint64_t pool, uint64_t pg, uint64_t epoch, recovered_pg_partition);
    void create_pg(uint64_t pool, uint64_t pg, std::vector<pg::osd_info_t>, uint64_t generation,
                   pm_complete, void*, pg::storage_policy);
    void delete_pg(uint64_t pool, uint64_t pg, uint64_t generation, pm_complete, void*, bool& irreversible);
    void active_pg(uint64_t pool, uint64_t pg, routed_shard target, pm_complete, void*);
    void fence_immutable(routed_shard target, uint64_t pool, uint64_t pg, uint64_t epoch, bool retire,
                        const std::vector<int32_t>& members, std::optional<pg::migration_grant>, pm_complete done);
    void stage_migration(uint64_t pool, uint64_t pg, std::vector<int32_t> sources,
                         pg::migration_grant, pg::storage_policy, bool activate, pm_complete);
    int select_migrated(uint64_t pool, uint64_t pg, uint64_t epoch, std::span<const int32_t> members,
                        pg::storage_policy, std::optional<uint64_t> previous_generation, uint64_t generation);
    int poll_migration();
    void stop_migrations(std::function<void()>);
    void read_migration(const osd::migration_read_request&, osd::migration_read_reply&, std::function<void(int)>);
    int refresh_peer_endpoints(routed_shard target, uint64_t pool, uint64_t pg, const std::vector<pg::osd_info_t>&,
                               pg::storage_policy, uint64_t epoch);
    void change_membership(routed_shard target, uint64_t pool, uint64_t pg,
                           const std::vector<pg::osd_info_t>&, utils::context*);
    void collect_recovered(recovery_map&);
    void observe_freeze(immutable::pg&, uint64_t pool, uint64_t id);
    void enable_repair(const immutable::pg&);
    int poll_repair();
    void stop_instances(utils::complete_fun, void*);
    bool on_owner() const;
    using instance = std::variant<std::monostate, std::shared_ptr<mutable_pg>, std::shared_ptr<immutable::pg>>;
    struct registry_entry {
        instance pg;
        bool deleting{};
        uint64_t generation{};
        bool ready{};
    };
    instance* find_pg(routed_shard shard, uint64_t pool, uint64_t pg);
    template<typename Run, typename Fail, typename Observe = std::nullptr_t>
    void with_local_pg(uint64_t pool, uint64_t pg, int missing, Run run, Fail fail,
                       Observe observe = nullptr);
    std::shared_ptr<raft_server_t> find_local_peer_raft(uint64_t pool, uint64_t pg);
    uint32_t _shard_id;
    spdk_thread* _owner;
    int _node_id;
    mutable_runtime& _mutable;
    std::shared_ptr<runtime::memory::dma_buffer_pool> _payload_pool;
    using pg_key = std::pair<uint64_t, uint64_t>;
    std::map<pg_key, registry_entry> _registry;
    using staging_key = std::pair<pg_key, uint64_t>;
    struct staged_entry {
        std::shared_ptr<immutable::pg> replica;
        std::optional<osd::immutable_config> source;
        std::string permit;
        std::chrono::steady_clock::time_point retry;
        bool complete{};
        bool activated{};
    };
    std::shared_ptr<immutable::migration::transfer> make_transfer(const staging_key&, const staged_entry&);
    void mark_target_completed(const staging_key&, staged_entry&, bool activated = false);
    std::map<staging_key, staged_entry> _staging;
    std::optional<staging_key> _migration_cursor;
    std::shared_ptr<immutable::migration::transfer> _migration;
    std::function<void()> _drain_migration;
    bool _migration_busy{};
    bool _migration_polling{};
    utils::simple_poller _migration_poller{_owner};
    std::shared_ptr<connect_cache> _connections;
    uint32_t _repair_interval_ms;
    utils::simple_poller _repair_poller;
    std::optional<pg_key> _repair_cursor;
    std::shared_ptr<bool> _repair_busy;
    std::shared_ptr<const pg_event_handlers> _events;
};
