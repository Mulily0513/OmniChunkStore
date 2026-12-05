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

#include "pg/manager.h"
#include "spdk/env.h"
#include "spdk/log.h"
#include "localstore/core/blob_manager.h"
#include "localstore/objectstore/blob_recovery.h"
#include "pg/blob_recovery.h"
#include "pg/blob_types.h"
#include "pg/mutable/raftgroup/disk_log.h"
#include "pg/mutable/raftgroup/pg_group.h"
#include "monitor_client/client.h"
#include "pg/mutable/chunk_state_machine.h"
#include "pg/mutable/raftgroup/raft_service.h"

SPDK_LOG_REGISTER_COMPONENT(osd)

struct pg_manager::mutable_state {
    pg_group_t groups;
    std::vector<std::map<std::string, std::shared_ptr<chunk_state_machine>>> machines;
    mutable_state(int node_id, std::shared_ptr<connect_cache> connections,
                  int heartbeat_msec, int lease_msec, int election_msec)
      : groups(node_id, connections,
          heartbeat_msec == 0 ? DEFAULT_HEARTBEAT_TIMER_PERIOD_MSEC : heartbeat_msec,
          lease_msec == 0 ? DEFAULT_LEASE_MAINTENANCE_GRACE : lease_msec,
          election_msec == 0 ? DEFAULT_ELECTION_TIMER_PERIOD_MSEC : election_msec)
      , machines(core_sharded::get_shard_cores().size()) {}
};
pg_manager::pg_manager(int node_id, std::shared_ptr<connect_cache> connections,
                       int heartbeat_msec, int lease_msec, int election_msec)
  : _mutable(std::make_unique<mutable_state>(node_id, connections, heartbeat_msec, lease_msec, election_msec))
  , _node_id(node_id)
  , _shard(core_sharded::get_core_sharded())
  , _shard_cores(core_sharded::get_shard_cores()) {
    _connections = connections;
    _immutable.resize(_shard_cores.size());
    _immutable_creating.resize(_shard_cores.size());
}
pg_manager::~pg_manager() = default;
mutable_pg pg_manager::get_mutable_pg(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id) {
    return mutable_pg(this, get_pg(shard_id, pool_id, pg_id), get_state_machine(shard_id, pool_id, pg_id));
}
std::shared_ptr<immutable::pg> pg_manager::get_immutable_pg(uint32_t shard, uint64_t pool, uint64_t id) {
    auto it = _immutable.at(shard).find(pg_id_to_name(pool, id));
    return it == _immutable.at(shard).end() ? nullptr : it->second;
}
std::unique_ptr<google::protobuf::Service> pg_manager::make_replication_service() {
    return std::make_unique<raft_service<pg_manager>>(this);
}
pg_group_t& pg_manager::get_pg_group() { return _mutable->groups; }
void pg_manager::create_peer_connection(int node_id, uint32_t shard_id,
                                       const std::string& address, int port, utils::complete_fun complete) {
    _mutable->groups.create_connect(node_id, shard_id, address, port, std::move(complete));
}
void pg_manager::remove_peer_connection(int node_id, utils::complete_fun complete) {
    _mutable->groups.remove_connect(node_id, std::move(complete));
}
void pg_manager::load_pgs_map(std::map<uint64_t, std::vector<utils::pg_info_type>>& pools) {
    _mutable->groups.load_pgs_map(pools);
    for (const auto& shard : _immutable) {
        for (const auto& [name, instance] : shard) {
            auto dot = name.find('.');
            utils::pg_info_type info{};
            info.pg_id = std::stoull(name.substr(dot + 1));
            info.active = false;
            pools[std::stoull(name.substr(0, dot))].push_back(std::move(info));
        }
    }
}

std::shared_ptr<chunk_state_machine> pg_manager::get_state_machine(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id) {
    std::string name = pg_id_to_name(pool_id, pg_id);
    if(_mutable->machines[shard_id].count(name) == 0)
        return nullptr;
    return _mutable->machines[shard_id][name];
}

std::shared_ptr<raft_server_t> pg_manager::get_pg(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id) {
    std::string name = pg_id_to_name(pool_id, pg_id);
    return _mutable->groups.get_pg(shard_id, name);
}

void pg_manager::add_state_machine(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, std::shared_ptr<chunk_state_machine> sm) {
    auto name = pg_id_to_name(pool_id, pg_id);
    _mutable->machines[shard_id][std::move(name)] = sm;
}

void pg_manager::remove_state_machine(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id) {
    auto name = pg_id_to_name(pool_id, pg_id);
    auto iter = _mutable->machines[shard_id].find(name);
    if(iter == _mutable->machines[shard_id].end())
        return;
    auto stm = iter->second;
    stm->stop(
      [this, shard_id, name](void *, int){
        _mutable->machines[shard_id].erase(name);
      },
      nullptr
    );
}

int pg_manager::add_pg_shard(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, int64_t revision_id) {
    std::string name = pg_id_to_name(pool_id, pg_id);
    _shard_table[std::move(name)] = shard_revision{shard_id, revision_id};
    return 0;
}

int pg_manager::remove_pg_shard(uint64_t pool_id, uint64_t pg_id) {
    std::string name = pg_id_to_name(pool_id, pg_id);
    auto ret = _shard_table.erase(std::move(name));
    if(ret == 0)
        return -EEXIST;
    return 0;
}


bool pg_manager::get_pg_shard(uint64_t pool_id, uint64_t pg_id, uint32_t &shard_id){
    std::string name = pg_id_to_name(pool_id, pg_id);
    if(_shard_table.count(name) == 0)
        return false;

    shard_id = _shard_table[name]._shard;
    return true;
}

struct make_log_context{
    uint64_t pool_id;
    uint64_t pg_id;
    std::vector<utils::osd_info_t> osds;
    uint32_t shard_id;
    int64_t revision_id;
    pg_manager* pm;
    pm_complete cb_fn;
    void *arg;
};

void pg_manager::make_log_done(void *arg, struct disk_log* dlog, int rberrno){
    make_log_context* mlc = (make_log_context*)arg;

    if(rberrno){
        SPDK_ERRLOG("pg %lu.%lu make_disk_log failed: %s\n", mlc->pool_id, mlc->pg_id, spdk_strerror(rberrno));
        mlc->cb_fn(mlc->arg, rberrno);
        delete mlc;
        return;
    }

    SPDK_INFOLOG(osd, "make_disk_log success  for pg %lu.%lu shard_id %u \n",
            mlc->pool_id, mlc->pg_id,  mlc->shard_id);
    pg_manager* pm = mlc->pm;
    auto sm = std::make_shared<chunk_state_machine>();
    auto pg = pg_id_to_name(mlc->pool_id, mlc->pg_id);
    sm->set_pg(pg);
    pm->add_state_machine(mlc->pool_id, mlc->pg_id, mlc->shard_id, sm);
    pm->get_pg_group().create_pg(sm, mlc->shard_id, mlc->pool_id, mlc->pg_id, std::move(mlc->osds),
            dlog, pm->_mon_client);
    mlc->cb_fn(mlc->arg, rberrno);
    delete mlc;
}

void pg_manager::create_pg(
        uint64_t pool_id, uint64_t pg_id, std::vector<utils::osd_info_t> osds,
        uint32_t shard_id, int64_t revision_id, pm_complete cb_fn, void *arg, bool immutable){
    if (immutable) {
        const auto name = pg_id_to_name(pool_id, pg_id);
        if (get_pg(shard_id, pool_id, pg_id)) { cb_fn(arg, -EINVAL); return; }
        if (auto instance = get_immutable_pg(shard_id, pool_id, pg_id)) {
            if (!instance->matches(osds)) { instance->freeze(); cb_fn(arg, -ENOTSUP); }
            else cb_fn(arg, 0);
            return;
        }
        if (!_immutable_creating[shard_id].insert(name).second) { cb_fn(arg, -EBUSY); return; }
        immutable::create(_node_id, shard_id, pool_id, pg_id, osds, _connections,
          [this, shard_id, name, cb_fn = std::move(cb_fn), arg](int rc, std::shared_ptr<immutable::pg> instance) {
              _immutable_creating[shard_id].erase(name);
              if (instance) _immutable[shard_id][name] = std::move(instance);
              cb_fn(arg, rc);
          });
        return;
    }
    if (get_immutable_pg(shard_id, pool_id, pg_id)) { cb_fn(arg, -EINVAL); return; }
    if (get_pg_group().get_pg(shard_id, pool_id, pg_id)) {
        // Monitor retries placement updates.  Do not allocate a second log
        // when the first asynchronous create has already materialized the PG.
        cb_fn(arg, 0);
        return;
    }
    make_log_context *ctx = new make_log_context{.pool_id = pool_id, .pg_id = pg_id, .osds = std::move(osds),
                    .shard_id = shard_id, .revision_id = revision_id, .pm = this, .cb_fn = std::move(cb_fn), .arg = arg};
    std::string pg = pg_id_to_name(pool_id, pg_id);
    make_disk_log(global_blobstore(shard_id), global_io_channel(shard_id), pg, make_log_done, ctx, shard_id);
}

int pg_manager::osd_state_is_not_active(){
    switch (_state) {
    case osd_state::OSD_STARTING:
        SPDK_WARNLOG("%s.\n", err::string_status(err::OSD_STARTING));
        return err::OSD_STARTING;
    case osd_state::OSD_ACTIVE:
        return 0;
    case osd_state::OSD_DOWN:
        SPDK_WARNLOG("%s.\n", err::string_status(err::OSD_DOWN));
        return err::OSD_DOWN;
    default:
        SPDK_WARNLOG("unknown osd state.\n");
        return err::RAFT_ERR_UNKNOWN;
    }
    return  0;
}

struct pm_arg{
    utils::context *complete;
    int res;
};

void pm_start_done(void *arg){
    pm_arg *pm = (pm_arg *)arg;
    pm->complete->complete(pm->res);
    delete pm;
}

void pg_manager::start(utils::context *complete, std::shared_ptr<monitor::client> mon_client){
    _mon_client = mon_client;
    auto cur_thread = spdk_get_thread();
    SPDK_INFOLOG(osd, "partition manager starting...\n");
    _mutable->groups.start(
      [this, complete, cur_thread](void *, int res){
        SPDK_INFOLOG(osd, "partition manager start done, res %d\n", res);
        set_osd_state(osd_state::OSD_ACTIVE);
        auto c_thread = spdk_get_thread();
        if(cur_thread != c_thread){
            pm_arg *arg = new pm_arg{.complete = complete, .res = res};
            spdk_thread_send_msg(cur_thread, pm_start_done, arg);
        }else{
            complete->complete(res);
        }
      },
      nullptr
    );
}

void pg_manager::stop_stm(uint64_t shard_id, utils::complete_fun fun, void *arg) {
    const auto count = _mutable->machines[shard_id].size() + _immutable[shard_id].size();
    if(count == 0){
        fun(arg, 0);
        return;
    }
    utils::multi_complete *complete = new utils::multi_complete(count, 1, fun, arg);
    for(auto& [_, stm] : _mutable->machines[shard_id]){
        stm->stop(utils::complete_done, complete);
    }
    for (auto& [_, instance] : _immutable[shard_id]) {
        instance->stop([complete](int rc) { complete->complete(rc); });
    }
}

void pg_manager::stop(utils::complete_fun fun, void *arg){
    if (_is_terminated) {
        return;
    }
    if(_state == osd_state::OSD_DOWN){
        return;
    }
    _state = osd_state::OSD_DOWN;
    uint64_t shard_id = 0;
    auto shard_num = _mutable->machines.size();
    if(shard_num == 0){
        fun(arg, 0);
        return;
    }
    utils::multi_complete *complete = new utils::multi_complete(shard_num, _shard_cores.size(), fun, arg);
    for(shard_id = 0; shard_id < shard_num; shard_id++){
        _shard.invoke_on(
          shard_id,
          [this, shard_id, complete](){

            _mutable->groups.stop(
              shard_id,
              [this, shard_id](void *arg, int serrno){
                SPDK_INFOLOG(osd, "stop pg in shard %lu, serrno %d\n", shard_id, serrno);
                utils::multi_complete *complete = (utils::multi_complete *)arg;
                if(serrno != 0){
                    complete->complete(serrno);
                    return;
                }

                stop_stm(shard_id, utils::complete_done, complete);
              },
              complete);
          });
    }
}

struct partition_op_ctx{
    pm_complete cb_fn;
    void *arg;
    int perrno;
    uint64_t pool_id;
    uint64_t pg_id;
    uint32_t shard_id;
    int64_t revision_id;
    pg_manager* pm;
    /*
     1 means create PG
     0 means delete PG
    */
    int op;
};

static void partition_op_done(void* arg){
    partition_op_ctx* ctx = (partition_op_ctx *)arg;
    SPDK_INFOLOG(osd, "partition_op_done, ctx->perrno %d pg %lu.%lu shard_id %u op %d\n", ctx->perrno,
            ctx->pool_id, ctx->pg_id, ctx->shard_id, ctx->op);
    if(ctx->perrno == 0){
        if(ctx->op == 0)
            ctx->pm->remove_pg_shard(ctx->pool_id, ctx->pg_id);
        else
            ctx->pm->add_pg_shard(ctx->pool_id, ctx->pg_id, ctx->shard_id, ctx->revision_id);
    }
    ctx->cb_fn(ctx->arg, ctx->perrno);
    delete ctx;
}

int pg_manager::create_partition(
        uint64_t pool_id, uint64_t pg_id, uint32_t core_index, std::vector<utils::osd_info_t>&& osds,
        int64_t revision_id, pm_complete&& cb_fn, void *arg, bool immutable){
    int state = osd_state_is_not_active();
    if(state != 0){
        cb_fn(arg, state);
        return state;
    }

    auto shard_id = core_index;

    auto cur_thread = spdk_get_thread();
    partition_op_ctx* ctx = new partition_op_ctx{.cb_fn = std::move(cb_fn), .arg = arg, .pool_id = pool_id,
                    .pg_id = pg_id, .shard_id = shard_id, .revision_id = revision_id, .pm = this, .op = 1};

    auto create_pg_done = [cur_thread](void *arg, int perrno){
        partition_op_ctx* ctx = (partition_op_ctx *)arg;
        ctx->perrno = perrno;
        // TCP RPC handlers run on a worker thread rather than an SPDK
        // thread.  In that case there is no caller thread to switch back to;
        // the completion already runs on an SPDK thread and can finish there.
        if(cur_thread && spdk_get_thread() != cur_thread)
            spdk_thread_send_msg(cur_thread, partition_op_done, arg);
        else
            partition_op_done(arg);
    };

    return _shard.invoke_on(
      shard_id,
      [this, pool_id, pg_id, osds = std::move(osds), revision_id, shard_id, ctx, immutable, create_pg_done = std::move(create_pg_done)](){
        SPDK_INFOLOG(osd, "create pg in core %u  shard_id %u pool_id %lu pg_id %lu \n",
            spdk_env_get_current_core(), shard_id, pool_id, pg_id);
        create_pg(pool_id, pg_id, std::move(osds), shard_id, revision_id, std::move(create_pg_done), ctx, immutable);
      });
}

void pg_manager::load_pg(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id, struct spdk_blob* blob,
                            object_store::container objects, pm_complete cb_fn, void *arg){
    const void* type = nullptr;
    size_t length = 0;
    blob_type blob_kind{};
    if (!spdk_blob_get_xattr_value(blob, "type", &type, &length) && length == sizeof(blob_kind))
        std::memcpy(&blob_kind, type, length);
    if (blob_kind == blob_type::immutable_pg) {
        std::shared_ptr<immutable::pg> instance;
        int rc = immutable::restore(_node_id, shard_id, pool_id, pg_id, blob, std::move(objects),
                                    _connections, &instance);
        if (!rc) _immutable[shard_id][pg_id_to_name(pool_id, pg_id)] = std::move(instance);
        cb_fn(arg, rc);
        return;
    }
    take_recovered_blob(shard_id, blob);
    auto dlog = make_disk_log(global_blobstore(shard_id), global_io_channel(shard_id), blob);
    // TODO: Why create chunk_state_machine first and then load? Could we construct object_store directly during creation?
    auto sm = std::make_shared<chunk_state_machine>();

    get_pg_group().load_pg(sm, shard_id, pool_id, pg_id, dlog,
      [this, cb_fn = std::move(cb_fn), objects = std::move(objects), sm, pool_id, pg_id, shard_id](void *arg, int lerrno){
        if(lerrno != 0){
            cb_fn(arg, lerrno);
            return;
        }
        // note: Put PG string directly into the object to avoid passing it later
        std::string pg = pg_id_to_name(pool_id, pg_id);
        SPDK_INFOLOG(osd, "[test] create pg:%s!\n", pg.c_str());
        sm->set_pg(pg);
        localstore::take_recovered_objects(shard_id, objects);
        sm->load_object(std::move(objects));
        add_state_machine(pool_id, pg_id, shard_id, sm);
        SPDK_INFOLOG(osd, "load pg done\n");
        cb_fn(arg, lerrno);
      },
      arg, _mon_client);
}

int pg_manager::load_partition(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id, struct spdk_blob* blob,
                            object_store::container objects, pm_complete&& cb_fn, void *arg){
    auto cur_thread = spdk_get_thread();
    partition_op_ctx* ctx = new partition_op_ctx{.cb_fn = std::move(cb_fn), .arg = arg, .pool_id = pool_id,
                    .pg_id = pg_id, .shard_id = shard_id, .revision_id = 0, .pm = this, .op = 1};

    auto load_pg_done = [cur_thread](void *arg, int perrno){
        partition_op_ctx* ctx = (partition_op_ctx *)arg;
        ctx->perrno = perrno;
        if(spdk_get_thread() != cur_thread)
            spdk_thread_send_msg(cur_thread, partition_op_done, arg);
        else
            partition_op_done(arg);
    };

    return _shard.invoke_on(
      shard_id,
      [this, pool_id, pg_id, blob, shard_id, ctx, load_pg_done = std::move(load_pg_done), objects = std::move(objects)](){
        SPDK_INFOLOG(osd, "load pg in core %u  shard_id %u pg %lu.%lu \n",
            spdk_env_get_current_core(), shard_id, pool_id, pg_id);
        load_pg(shard_id, pool_id, pg_id, blob, std::move(objects), std::move(load_pg_done), ctx);
    });
}

void pg_manager::delete_pg(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, pm_complete cb_fn, void *arg){
    if (auto instance = get_immutable_pg(shard_id, pool_id, pg_id)) {
        instance->freeze();
        cb_fn(arg, -ENOTSUP); // Destructive pool removal needs a retired-configuration barrier.
        return;
    }
    _mutable->groups.delete_pg(
      shard_id,
      pool_id,
      pg_id,
      [this, cb_fn = std::move(cb_fn), pool_id, pg_id, shard_id](void *arg, int lerrno){
        SPDK_INFOLOG(osd, "delete pg %lu.%lu done, rberrno %d\n", pool_id, pg_id, lerrno);
        if(lerrno != 0){
            cb_fn(arg, lerrno);
            return;
        }

        auto stm = get_state_machine(shard_id, pool_id, pg_id);
        if(!stm){
            cb_fn(arg, 0);
            return;
        }
        auto destroy_objects = [this, pool_id, pg_id, shard_id, cb_fn = std::move(cb_fn)](void* arg, int rberrno){
            SPDK_INFOLOG(osd, "delete pg %lu.%lu object done, rberrno %d\n", pool_id, pg_id, rberrno);
            if(rberrno == 0){
                remove_state_machine(pool_id, pg_id, shard_id);
            }

            cb_fn(arg, rberrno);
        };
        stm->destroy_objects(std::move(destroy_objects), arg);
      },
      arg);
}

int pg_manager::delete_partition(uint64_t pool_id, uint64_t pg_id, pm_complete&& cb_fn, void *arg){
    uint32_t shard_id;
    int state = osd_state_is_not_active();
    if(state != 0){
        cb_fn(arg, state);
        return state;
    }

    if(!get_pg_shard(pool_id, pg_id, shard_id)){
        cb_fn(arg, 0);
        return 0;
    }

    auto cur_thread = spdk_get_thread();
    partition_op_ctx* ctx = new partition_op_ctx{.cb_fn = std::move(cb_fn), .arg = arg, .pool_id = pool_id,
                    .pg_id = pg_id, .shard_id = shard_id, .revision_id = 0, .pm = this, .op = 0};

    auto delete_pg_done = [cur_thread](void *arg, int perrno){
        partition_op_ctx* ctx = (partition_op_ctx *)arg;
        ctx->perrno = perrno;
        if(spdk_get_thread() != cur_thread)
            spdk_thread_send_msg(cur_thread, partition_op_done, arg);
        else
            partition_op_done(arg);
    };

    return _shard.invoke_on(
      shard_id,
      [this, pool_id, pg_id, shard_id, ctx, delete_pg_done = std::move(delete_pg_done)](){
        SPDK_INFOLOG(osd, "delete pg in core %u shard_id %u pool_id %lu pg_id %lu \n",
            spdk_env_get_current_core(), shard_id, pool_id, pg_id);
        delete_pg(pool_id, pg_id, shard_id, std::move(delete_pg_done), ctx);
      });
}

void pg_manager::active_pg(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, pm_complete cb_fn, void *arg){
    if (get_immutable_pg(shard_id, pool_id, pg_id)) { cb_fn(arg, 0); return; }
    cb_fn(arg, _mutable->groups.active_pg(shard_id, pool_id, pg_id));
}

int pg_manager::active_partition(uint64_t pool_id, uint64_t pg_id, pm_complete&& cb_fn, void *arg) {
    uint32_t shard_id;
    int state = osd_state_is_not_active();
    if(state != 0){
        cb_fn(arg, state);
        return state;
    }

    if(!get_pg_shard(pool_id, pg_id, shard_id)){
        cb_fn(arg, err::RAFT_ERR_NOT_FOUND_PG);
        return err::RAFT_ERR_NOT_FOUND_PG;
    }

    auto cur_thread = spdk_get_thread();
    partition_op_ctx* ctx = new partition_op_ctx{.cb_fn = std::move(cb_fn), .arg = arg, .pool_id = pool_id,
                    .pg_id = pg_id, .shard_id = shard_id, .revision_id = 0, .pm = this, .op = 1};

    auto activate_pg_done = [cur_thread](void *arg, int perrno){
        partition_op_ctx* ctx = (partition_op_ctx *)arg;
        ctx->perrno = perrno;
        SPDK_INFOLOG(osd, "activate pg %lu.%lu done\n", ctx->pool_id, ctx->pg_id);
        if(spdk_get_thread() != cur_thread)
            spdk_thread_send_msg(cur_thread, partition_op_done, arg);
        else
            partition_op_done(arg);
    };

    return _shard.invoke_on(
      shard_id,
      [this, pool_id, pg_id, shard_id, ctx, activate_pg_done = std::move(activate_pg_done)](){
        SPDK_INFOLOG(osd, "activate pg in core %u shard_id %u pool_id %lu pg_id %lu \n",
            spdk_env_get_current_core(), shard_id, pool_id, pg_id);
        active_pg(pool_id, pg_id, shard_id, std::move(activate_pg_done), ctx);
      });
}

int pg_manager::refresh_pg_peer_endpoints(
  uint64_t pool_id,
  uint64_t pg_id,
  uint32_t shard_id,
  std::vector<utils::osd_info_t> osds,
  pm_complete&& cb_fn,
  void *arg) {
    if (shard_id >= _shard_cores.size()) {
        cb_fn(arg, err::E_INVAL);
        return err::E_INVAL;
    }

    return _shard.invoke_on(
      shard_id,
      [this, pool_id, pg_id, shard_id, osds = std::move(osds),
       cb_fn = std::move(cb_fn), arg]() mutable {
          if (auto instance = get_immutable_pg(shard_id, pool_id, pg_id)) {
              if (!instance->matches(osds)) instance->freeze();
              cb_fn(arg, instance->matches(osds) ? 0 : -ENOTSUP);
              return;
          }
          cb_fn(arg, _mutable->groups.refresh_pg_peer_endpoints(shard_id, pool_id, pg_id, osds));
      });
}


int pg_manager::change_pg_membership(uint64_t pool_id, uint64_t pg_id, std::vector<utils::osd_info_t> new_osds, utils::context* complete){
    uint32_t shard_id;
    int state = osd_state_is_not_active();
    if(state != 0){
        if(complete)
            complete->complete(state);
        return state;
    }

    if(!get_pg_shard(pool_id, pg_id, shard_id)){
        SPDK_INFOLOG(osd, "not found pg %lu.%lu\n", pool_id, pg_id);
        if(complete)
            complete->complete(err::RAFT_ERR_NOT_FOUND_PG);
        return err::RAFT_ERR_NOT_FOUND_PG;
    }

    return _shard.invoke_on(
      shard_id,
      [this, pool_id, pg_id, shard_id, new_osds = std::move(new_osds), complete]() mutable{
        SPDK_INFOLOG(osd, "change pg membership in core %u shard_id %u pool_id %lu pg_id %lu \n",
            spdk_env_get_current_core(), shard_id, pool_id, pg_id);
        std::vector<raft_node_info> osd_infos;
        if (auto instance = get_immutable_pg(shard_id, pool_id, pg_id)) {
            instance->freeze();
            if (complete) complete->complete(-ENOTSUP);
            return;
        }
        for(auto& new_osd : new_osds){
            raft_node_info osd_info;
            osd_info.set_node_id(new_osd.node_id);
            osd_info.set_addr(new_osd.address);
            osd_info.set_port(new_osd.sharded_ports.at(shard_id).port);
            osd_infos.emplace_back(std::move(osd_info));
        }
        get_pg_group().change_pg_membership(shard_id, pool_id, pg_id, std::move(osd_infos), complete);
      });

}

void register_pg_blob_recovery(blob_scan_handlers& handlers, std::vector<pg_blob_index>& indexes) {
    blob_scan_handler partition_handler{true, [&indexes](uint32_t shard, spdk_blob* blob) {
        auto attrs = log_xattr::parse_xattr(blob);
        if (!attrs || attrs->shard_id != shard) {
            SPDK_ERRLOG("invalid PG metadata for blob %lu in shard %u\n", spdk_blob_get_id(blob), shard);
            return -EINVAL;
        }
        indexes[shard].insert_or_assign(std::move(attrs->pg), blob);
        return 0;
    }};
    handlers.emplace(blob_type::log, partition_handler);
    handlers.emplace(blob_type::immutable_pg, std::move(partition_handler));
}
