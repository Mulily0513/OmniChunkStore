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
#include "pg/types.h"
#include "pg/mutable/pg.h"
#include "pg/immutable/pg.h"
#include "runtime/core_sharded.h"
#include "runtime/utils.h"
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>
class connect_cache;
class pg_group_t;
struct disk_log;
namespace monitor { class client; }
template<class> class raft_service;
using pm_complete = std::function<void(void*, int)>;
class pg_manager : public std::enable_shared_from_this<pg_manager> {
public:
    pg_manager(int node_id, std::shared_ptr<connect_cache> connections,
               int heartbeat_msec = 0, int lease_msec = 0, int election_msec = 0);
    ~pg_manager();
    void start(utils::context *complete, std::shared_ptr<monitor::client> mon_client);

    void stop(utils::complete_fun fun, void *arg);

    int create_partition(uint64_t pool_id, uint64_t pg_id, uint32_t core_index, std::vector<utils::osd_info_t>&& osds,
                        int64_t revision_id, pm_complete&& cb_fn, void *arg, bool immutable = false);
    int delete_partition(uint64_t pool_id, uint64_t pg_id, pm_complete&& cb_fn, void *arg);
    int load_partition(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id, struct spdk_blob* blob,
                        object_store::container objects, pm_complete&& func, void *arg);
    int active_partition(uint64_t pool_id, uint64_t pg_id, pm_complete&& cb_fn, void *arg);
    int refresh_pg_peer_endpoints(
      uint64_t pool_id,
      uint64_t pg_id,
      uint32_t shard_id,
      std::vector<utils::osd_info_t> osds,
      pm_complete&& cb_fn,
      void *arg);

    bool get_pg_shard(uint64_t pool_id, uint64_t pg_id, uint32_t &shard_id);

    mutable_pg get_mutable_pg(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id);
    std::shared_ptr<immutable::pg> get_immutable_pg(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id);
    std::unique_ptr<google::protobuf::Service> make_replication_service();
    void create_peer_connection(int node_id, uint32_t shard_id,
                                const std::string& address, int port, utils::complete_fun complete);
    void remove_peer_connection(int node_id, utils::complete_fun complete);
    void load_pgs_map(std::map<uint64_t, std::vector<utils::pg_info_type>>& pools);
    int change_pg_membership(uint64_t pool_id, uint64_t pg_id,
                             std::vector<utils::osd_info_t> new_osds, utils::context* complete);
    core_sharded& get_shard() { return _shard; }
    int get_current_node_id() { return _node_id; }
    void set_osd_state(osd_state state) { _state = state; }
    bool is_terminated() { return _is_terminated; }
    int add_pg_shard(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, int64_t revision_id);
    int remove_pg_shard(uint64_t pool_id, uint64_t pg_id);
private:
    template<class> friend class raft_service;
    struct mutable_state;
    static void make_log_done(void* arg, disk_log* dlog, int result);
    void load_pg(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id, struct spdk_blob* blob,
                        object_store::container objects, pm_complete cb_fn, void *arg);
    void create_pg(uint64_t pool_id, uint64_t pg_id, std::vector<utils::osd_info_t> osds, uint32_t shard_id,
                        int64_t revision_id, pm_complete cb_fn, void *arg, bool immutable = false);
    void delete_pg(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, pm_complete cb_fn, void *arg);
    void active_pg(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, pm_complete cb_fn, void *arg);

    void stop_stm(uint64_t shard_id, utils::complete_fun fun, void* arg);
    int osd_state_is_not_active();
    pg_group_t& get_pg_group();
    std::shared_ptr<raft_server_t> get_pg(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id);
    std::shared_ptr<chunk_state_machine> get_state_machine(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id);
    void add_state_machine(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id,
                     std::shared_ptr<chunk_state_machine> machine);
    void remove_state_machine(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id);
    std::unique_ptr<mutable_state> _mutable;
    std::shared_ptr<connect_cache> _connections;
    std::vector<std::map<std::string, std::shared_ptr<immutable::pg>>> _immutable;
    std::vector<std::set<std::string>> _immutable_creating;
    int _node_id;
    std::map<std::string, shard_revision> _shard_table;
    core_sharded& _shard;
    std::vector<uint32_t> _shard_cores;
    osd_state _state{osd_state::OSD_STARTING};
    std::shared_ptr<monitor::client> _mon_client;
    bool _is_terminated{false};
};
