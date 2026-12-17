#include "service/controlplane/pg_lifecycle.h"

#include "error.h"
#include "pg/blob_recovery.h"
#include "pg/mutable_runtime.h"
#include "spdk/env.h"
#include "spdk/log.h"
#include <boost/property_tree/ptree.hpp>

SPDK_LOG_REGISTER_COMPONENT(osd)

pg_lifecycle::timing pg_lifecycle::read_timing(const boost::property_tree::ptree& settings) {
    auto read = [&settings](const char* key) {
        if (!settings.count(key)) return 0;
        const auto value = settings.get<int>(key);
        if (value < 500 || value > 30000) {
            throw std::invalid_argument(std::string(key) + " must be in [500,30000] milliseconds");
        }
        return value;
    };
    return {read("raft_heartbeat_period_time_msec"), read("raft_lease_time_msec"),
            read("raft_election_timeout_msec")};
}

pg_lifecycle::pg_lifecycle(int node_id, std::shared_ptr<connect_cache> connections,
                       int heartbeat_msec, int lease_msec, int election_msec,
                       std::vector<std::shared_ptr<runtime::memory::dma_buffer_pool>> payload_pools)
  : _mutable(std::make_unique<mutable_runtime>(node_id, std::move(connections), heartbeat_msec, lease_msec, election_msec))
  , _shard(core_sharded::get_core_sharded())
  , _shard_cores(core_sharded::get_shard_cores()) {
    _managers.reserve(_shard_cores.size());
    _recovered_pgs.resize(_shard_cores.size());
    for (uint32_t shard = 0; shard < _shard_cores.size(); ++shard) {
        _managers.push_back(std::make_unique<pg_manager>(shard, _shard.thread_for_shard(shard), node_id,
            *_mutable, shard < payload_pools.size() ? std::move(payload_pools[shard]) : nullptr));
    }
}
pg_lifecycle::~pg_lifecycle() = default;

bool pg_lifecycle::publish_route(uint64_t pool, uint64_t pg, const std::function<bool(route&)>& update) {
    auto& bucket = _routes[bucket_index(pool, pg)];
    const auto key = std::pair{pool, pg};
    auto old = std::atomic_load_explicit(&bucket, std::memory_order_acquire);
    for (;;) {
        route value;
        if (old) {
            if (auto present = old->find(key); present != old->end()) value = present->second;
        }
        if (!update(value)) return false;
        auto next = old ? std::make_shared<route_bucket>(*old) : std::make_shared<route_bucket>();
        if (value.location) (*next)[key] = value;
        else next->erase(key);
        if (std::atomic_compare_exchange_weak_explicit(&bucket, &old, std::shared_ptr<const route_bucket>(std::move(next)),
                                         std::memory_order_acq_rel, std::memory_order_acquire)) return true;
    }
}

int pg_lifecycle::reserve_pg_shard(uint64_t pool, uint64_t pg, uint32_t shard, int64_t revision, bool& existing) {
    int result{};
    publish_route(pool, pg, [&](route& value) {
        existing = value.location.has_value();
        if (existing) {
            result = value.location->_shard != shard ? -EINVAL :
                ((value.creating || value.deleting || value.quarantined) ? -EBUSY : 0);
            if (result) return false;
        } else {
            result = 0;
            value.location = shard_revision{shard, revision};
            value.generation = _next_generation.fetch_add(1, std::memory_order_relaxed);
        }
        value.creating = true;
        return true;
    });
    return result;
}

int pg_lifecycle::add_pg_shard(uint64_t pool, uint64_t pg, uint32_t shard, int64_t revision) {
    publish_route(pool, pg, [&](route& value) {
        if (!value.creating || !value.location || value.location->_shard != shard) return false;
        value.location->_revision = revision;
        value.creating = false;
        return true;
    });
    return 0;
}

int pg_lifecycle::remove_pg_shard(uint64_t pool, uint64_t pg) {
    return publish_route(pool, pg, [](route& value) {
        if (!value.location) return false;
        value = {};
        return true;
    }) ? 0 : -ENOENT;
}

bool pg_lifecycle::get_pg_shard(uint64_t pool, uint64_t pg, routed_shard& shard) {
    auto snapshot = std::atomic_load_explicit(&_routes[bucket_index(pool, pg)], std::memory_order_acquire);
    if (!snapshot) return false;
    const auto entry = snapshot->find({pool, pg});
    if (entry == snapshot->end() || (entry->second.creating || entry->second.deleting || entry->second.quarantined)) return false;
    shard = {entry->second.location->_shard, entry->second.generation};
    return true;
}

uint64_t pg_lifecycle::generation(uint64_t pool, uint64_t pg) const {
    const auto bucket = std::atomic_load_explicit(&_routes[bucket_index(pool, pg)], std::memory_order_acquire);
    return bucket->at({pool, pg}).generation;
}

int pg_lifecycle::osd_state_is_not_active(){
    switch (_state.load(std::memory_order_acquire)) {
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
        return err::PG_OPERATION_FAILED;
    }
    return  0;
}

bool pg_lifecycle::begin_lifecycle() {
    std::lock_guard lock(_lifecycle_mutex);
    if (_state.load() == osd_state::OSD_DOWN) return false;
    ++_lifecycle_operations;
    return true;
}

void pg_lifecycle::finish_lifecycle() {
    bool stop_now;
    {
        std::lock_guard lock(_lifecycle_mutex);
        stop_now = --_lifecycle_operations == 0 && !_stop_waiters.empty();
    }
    if (stop_now) {
        stop_shards([self = shared_from_this()](void*, int rc) { self->complete_stop(rc); }, nullptr);
    }
}

void pg_lifecycle::start(utils::context* complete, std::shared_ptr<const pg_event_handlers> events) {
    if (!begin_lifecycle()) return complete->complete(-ESHUTDOWN);
    for (auto& manager : _managers) manager->_events = events;
    auto* origin = spdk_get_thread();
    _mutable->start([self = shared_from_this(), complete, origin](void*, int rc) {
        if (!rc) {
            auto starting = osd_state::OSD_STARTING;
            if (!self->_state.compare_exchange_strong(starting, osd_state::OSD_ACTIVE)) rc = -ESHUTDOWN;
        }
        auto finish = [self, complete, rc] {
            complete->complete(rc);
            self->finish_lifecycle();
        };
        if (origin && origin != spdk_get_thread()) {
            auto pending = std::make_unique<decltype(finish)>(finish);
            if (spdk_thread_send_msg(origin, [](void* arg) {
                std::unique_ptr<decltype(finish)> task(static_cast<decltype(finish)*>(arg));
                (*task)();
            }, pending.get()) == 0) {
                pending.release();
                return;
            }
        }
        finish();
    }, nullptr);
}

void pg_lifecycle::stop(utils::complete_fun fun, void* arg) {
    std::optional<int> completed;
    bool stop_now = false;
    {
        std::lock_guard lock(_lifecycle_mutex);
        completed = _stop_result;
        if (!completed) {
            const auto previous = _state.exchange(osd_state::OSD_DOWN);
            _stop_waiters.emplace_back([fun = std::move(fun), arg](int rc) { fun(arg, rc); });
            stop_now = previous != osd_state::OSD_DOWN && _lifecycle_operations == 0;
        }
    }
    if (completed) return fun(arg, *completed);
    if (stop_now) {
        stop_shards([self = shared_from_this()](void*, int rc) { self->complete_stop(rc); }, nullptr);
    }
}

void pg_lifecycle::complete_stop(int rc) {
    std::vector<std::function<void(int)>> waiters;
    {
        std::lock_guard lock(_lifecycle_mutex);
        _stop_result = rc;
        waiters.swap(_stop_waiters);
    }
    for (auto& done : waiters) done(rc);
}

void pg_lifecycle::stop_shards(utils::complete_fun fun, void* arg) {
    uint64_t shard_id = 0;
    auto shard_num = _managers.size();
    if(shard_num == 0){
        fun(arg, 0);
        return;
    }
    utils::multi_complete *complete = new utils::multi_complete(shard_num, _shard_cores.size(), fun, arg);
    for(shard_id = 0; shard_id < shard_num; shard_id++){
        const auto rc = _shard.invoke_on(
          shard_id,
          [this, shard_id, complete](){

            _mutable->stop(
              shard_id,
              [this, shard_id](void *arg, int serrno){
                SPDK_INFOLOG(osd, "stop pg in shard %lu, serrno %d\n", shard_id, serrno);
                utils::multi_complete *complete = (utils::multi_complete *)arg;
                if(serrno != 0){
                    complete->complete(serrno);
                    return;
                }

                local(shard_id).stop_instances(utils::complete_done, complete);
              },
              complete);
          });
        if (rc) complete->complete(rc);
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
    pg_lifecycle* pm;
    /*
     1 means create PG
     0 means delete PG
     2 means activate PG
    */
    int op;
    bool irreversible{};
    bool existing{};
    std::shared_ptr<pg_lifecycle> lifecycle;
};

void pg_lifecycle::partition_op_done(void* arg){
    partition_op_ctx* ctx = (partition_op_ctx *)arg;
    SPDK_INFOLOG(osd, "partition_op_done, ctx->perrno %d pg %lu.%lu shard_id %u op %d\n", ctx->perrno,
            ctx->pool_id, ctx->pg_id, ctx->shard_id, ctx->op);
    if(ctx->perrno == 0){
        if(ctx->op == 0)
            ctx->pm->remove_pg_shard(ctx->pool_id, ctx->pg_id);
        else if (ctx->op == 1)
            ctx->pm->add_pg_shard(ctx->pool_id, ctx->pg_id, ctx->shard_id, ctx->revision_id);
    }
    if (ctx->perrno && ctx->op == 1) {
        ctx->pm->publish_route(ctx->pool_id, ctx->pg_id, [ctx](route& value) {
            if (!value.creating || value.location->_shard != ctx->shard_id) return false;
            if (ctx->existing) value.creating = false;
            else value = {};
            return true;
        });
    }
    if (ctx->perrno && ctx->op == 0) {
        ctx->pm->publish_route(ctx->pool_id, ctx->pg_id, [ctx](route& value) {
            if (!value.location) return false;
            value.deleting = false;
            value.quarantined |= ctx->irreversible;
            return true;
        });
    }
    auto owner = std::move(ctx->lifecycle);
    ctx->cb_fn(ctx->arg, ctx->perrno);
    delete ctx;
    if (owner) owner->finish_lifecycle();
}

int pg_lifecycle::create_partition(
        uint64_t pool_id, uint64_t pg_id, uint32_t core_index, std::vector<pg::osd_info_t>&& osds,
        int64_t revision_id, pm_complete&& cb_fn, void *arg, bool immutable){
    int state = osd_state_is_not_active();
    if(state != 0){
        cb_fn(arg, state);
        return state;
    }

    auto shard_id = core_index;
    if (shard_id >= _managers.size()) {
        cb_fn(arg, -EINVAL);
        return -EINVAL;
    }
    if (!begin_lifecycle()) {
        cb_fn(arg, -ESHUTDOWN);
        return -ESHUTDOWN;
    }
    bool existing{};
    if (const int rc = reserve_pg_shard(pool_id, pg_id, shard_id, revision_id, existing); rc) {
        cb_fn(arg, rc);
        finish_lifecycle();
        return rc;
    }

    auto cur_thread = spdk_get_thread();
    partition_op_ctx* ctx = new partition_op_ctx{.cb_fn = std::move(cb_fn), .arg = arg, .pool_id = pool_id,
                    .pg_id = pg_id, .shard_id = shard_id, .revision_id = revision_id, .pm = this, .op = 1, .existing = existing, .lifecycle = shared_from_this()};

    auto create_pg_done = [cur_thread](void *arg, int perrno){
        partition_op_ctx* ctx = (partition_op_ctx *)arg;
        ctx->perrno = perrno;
        // TCP RPC handlers run on a worker thread rather than an SPDK
        // thread.  In that case there is no caller thread to switch back to;
        // the completion already runs on an SPDK thread and can finish there.
        if (cur_thread && spdk_get_thread() != cur_thread &&
            spdk_thread_send_msg(cur_thread, partition_op_done, arg) == 0) return;
        partition_op_done(arg);
    };

    const auto rc = _shard.invoke_on(
      shard_id,
      [this, pool_id, pg_id, osds = std::move(osds), incarnation = generation(pool_id, pg_id), shard_id, ctx, immutable, create_pg_done = std::move(create_pg_done)](){
        SPDK_INFOLOG(osd, "create pg in core %u  shard_id %u pool_id %lu pg_id %lu \n",
            spdk_env_get_current_core(), static_cast<uint32_t>(shard_id), pool_id, pg_id);
        local(shard_id).create_pg(pool_id, pg_id, std::move(osds), incarnation, std::move(create_pg_done), ctx, immutable);
      });
    if (rc) {
        ctx->perrno = rc;
        partition_op_done(ctx);
    }
    return rc;
}

int pg_lifecycle::load_partition(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id, recovered_partition partition, pm_complete&& cb_fn, void *arg){
    bool existing{};
    if (const auto rc = reserve_pg_shard(pool_id, pg_id, shard_id, 0, existing); rc) {
        cb_fn(arg, rc);
        return rc;
    }
    if (existing) {
        publish_route(pool_id, pg_id, [](route& value) { value.creating = false; return true; });
        cb_fn(arg, -EEXIST);
        return -EEXIST;
    }
    auto cur_thread = spdk_get_thread();
    partition_op_ctx* ctx = new partition_op_ctx{.cb_fn = std::move(cb_fn), .arg = arg, .pool_id = pool_id,
                    .pg_id = pg_id, .shard_id = shard_id, .revision_id = 0, .pm = this, .op = 1};

    auto load_pg_done = [cur_thread](void *arg, int perrno){
        partition_op_ctx* ctx = (partition_op_ctx *)arg;
        ctx->perrno = perrno;
        if (cur_thread && spdk_get_thread() != cur_thread &&
            spdk_thread_send_msg(cur_thread, partition_op_done, arg) == 0) return;
        partition_op_done(arg);
    };

    const auto rc = _shard.invoke_on(
      shard_id,
      [this, pool_id, pg_id, shard_id, incarnation = generation(pool_id, pg_id), ctx, load_pg_done = std::move(load_pg_done),
       partition = std::move(partition)]() mutable {
        SPDK_INFOLOG(osd, "load pg in core %u  shard_id %u pg %lu.%lu \n",
            spdk_env_get_current_core(), static_cast<uint32_t>(shard_id), pool_id, pg_id);
        local(shard_id).load_pg(pool_id, pg_id, incarnation, std::move(partition), std::move(load_pg_done), ctx);
    });
    if (rc) {
        ctx->perrno = rc;
        partition_op_done(ctx);
    }
    return rc;
}

int pg_lifecycle::delete_partition(uint64_t pool_id, uint64_t pg_id, pm_complete&& cb_fn, void *arg){
    uint32_t shard_id;
    int state = osd_state_is_not_active();
    if(state != 0){
        cb_fn(arg, state);
        return state;
    }

    if (!begin_lifecycle()) {
        cb_fn(arg, -ESHUTDOWN);
        return -ESHUTDOWN;
    }
    int result = 0;
    const bool reserved = publish_route(pool_id, pg_id, [&](route& value) {
        result = 0;
        if (!value.location) return false;
        if (value.creating || value.deleting) {
            result = -EBUSY;
            return false;
        }
        shard_id = value.location->_shard;
        value.deleting = true;
        return true;
    });
    if (!reserved) {
        cb_fn(arg, result);
        finish_lifecycle();
        return result;
    }

    auto cur_thread = spdk_get_thread();
    partition_op_ctx* ctx = new partition_op_ctx{.cb_fn = std::move(cb_fn), .arg = arg, .pool_id = pool_id,
                    .pg_id = pg_id, .shard_id = shard_id, .revision_id = 0, .pm = this, .op = 0, .lifecycle = shared_from_this()};

    auto delete_pg_done = [cur_thread](void *arg, int perrno){
        partition_op_ctx* ctx = (partition_op_ctx *)arg;
        ctx->perrno = perrno;
        if (cur_thread && spdk_get_thread() != cur_thread &&
            spdk_thread_send_msg(cur_thread, partition_op_done, arg) == 0) return;
        partition_op_done(arg);
    };

    const auto rc = _shard.invoke_on(
      shard_id,
      [this, pool_id, pg_id, shard_id, incarnation = generation(pool_id, pg_id), ctx, delete_pg_done = std::move(delete_pg_done)](){
        SPDK_INFOLOG(osd, "delete pg in core %u shard_id %u pool_id %lu pg_id %lu \n",
            spdk_env_get_current_core(), static_cast<uint32_t>(shard_id), pool_id, pg_id);
        local(shard_id).delete_pg(pool_id, pg_id, incarnation, std::move(delete_pg_done), ctx, ctx->irreversible);
      });
    if (rc) {
        ctx->perrno = rc;
        partition_op_done(ctx);
    }
    return rc;
}

int pg_lifecycle::active_partition(uint64_t pool_id, uint64_t pg_id, pm_complete&& cb_fn, void *arg) {
    routed_shard shard_id;
    int state = osd_state_is_not_active();
    if(state != 0){
        cb_fn(arg, state);
        return state;
    }

    if(!get_pg_shard(pool_id, pg_id, shard_id)){
        cb_fn(arg, err::PG_NOT_FOUND);
        return err::PG_NOT_FOUND;
    }

    auto cur_thread = spdk_get_thread();
    partition_op_ctx* ctx = new partition_op_ctx{.cb_fn = std::move(cb_fn), .arg = arg, .pool_id = pool_id,
                    .pg_id = pg_id, .shard_id = shard_id, .revision_id = 0, .pm = this, .op = 2};

    auto activate_pg_done = [cur_thread](void *arg, int perrno){
        partition_op_ctx* ctx = (partition_op_ctx *)arg;
        ctx->perrno = perrno;
        SPDK_INFOLOG(osd, "activate pg %lu.%lu done\n", ctx->pool_id, ctx->pg_id);
        if (cur_thread && spdk_get_thread() != cur_thread &&
            spdk_thread_send_msg(cur_thread, partition_op_done, arg) == 0) return;
        partition_op_done(arg);
    };

    const auto rc = _shard.invoke_on(
      shard_id,
      [this, pool_id, pg_id, shard_id, ctx, activate_pg_done = std::move(activate_pg_done)](){
        SPDK_INFOLOG(osd, "activate pg in core %u shard_id %u pool_id %lu pg_id %lu \n",
            spdk_env_get_current_core(), static_cast<uint32_t>(shard_id), pool_id, pg_id);
        local(shard_id).active_pg(pool_id, pg_id, shard_id, std::move(activate_pg_done), ctx);
      });
    if (rc) {
        ctx->perrno = rc;
        partition_op_done(ctx);
    }
    return rc;
}

int pg_lifecycle::refresh_pg_peer_endpoints(
  uint64_t pool_id,
  uint64_t pg_id,
  uint32_t shard_id,
  std::vector<pg::osd_info_t> osds,
  pm_complete&& cb_fn,
  void *arg) {
    if (shard_id >= _shard_cores.size()) {
        cb_fn(arg, -EINVAL);
        return -EINVAL;
    }

    routed_shard target;
    if (!get_pg_shard(pool_id, pg_id, target) || target.shard != shard_id) {
        cb_fn(arg, err::PG_NOT_FOUND);
        return err::PG_NOT_FOUND;
    }
    const auto rc = _shard.invoke_on(
      target,
      [this, pool_id, pg_id, target, osds = std::move(osds),
       cb_fn, arg] {
          cb_fn(arg, local(target).refresh_peer_endpoints(target, pool_id, pg_id, osds));
      });
    if (rc) cb_fn(arg, rc);
    return rc;
}


int pg_lifecycle::change_pg_membership(uint64_t pool_id, uint64_t pg_id, std::vector<pg::osd_info_t> new_osds, utils::context* complete){
    routed_shard shard_id;
    int state = osd_state_is_not_active();
    if(state != 0){
        if(complete)
            complete->complete(state);
        return state;
    }

    if(!get_pg_shard(pool_id, pg_id, shard_id)){
        SPDK_INFOLOG(osd, "not found pg %lu.%lu\n", pool_id, pg_id);
        if(complete)
            complete->complete(err::PG_NOT_FOUND);
        return err::PG_NOT_FOUND;
    }

    const auto rc = _shard.invoke_on(
      shard_id,
      [this, pool_id, pg_id, shard_id, new_osds = std::move(new_osds), complete] {
        SPDK_INFOLOG(osd, "change pg membership in core %u shard_id %u pool_id %lu pg_id %lu \n",
            spdk_env_get_current_core(), static_cast<uint32_t>(shard_id), pool_id, pg_id);
        local(shard_id).change_membership(shard_id, pool_id, pg_id, new_osds, complete);
      });
    if (rc && complete) complete->complete(rc);
    return rc;
}

struct pg_lifecycle::recovery_shard {
    pg_lifecycle* manager;
    uint32_t shard;
    pg_recovery::partition_index partitions;
    localstore::object_blob_index objects;
    utils::context* done;

    static void next(void* arg, int result) {
        std::unique_ptr<recovery_shard> state(static_cast<recovery_shard*>(arg));
        if (result || state->partitions.empty()) {
            if (!result) {
                for (const auto& [name, _] : state->objects) {
                    SPDK_ERRLOG("Orphaned object blobs for PG %s on shard %u; refusing recovery\n",
                                name.c_str(), state->shard);
                    result = -EUCLEAN;
                }
            }
            if (!result) state->manager->local(state->shard).collect_recovered(state->manager->_recovered_pgs[state->shard]);
            state->done->complete(result);
            return;
        }

        auto entry = state->partitions.extract(state->partitions.begin());
        const auto& name = entry.key();
        const auto dot = name.find('.');
        uint64_t pool_id, pg_id;
        try {
            if (dot == std::string::npos) {
                state->done->complete(-EINVAL);
                return;
            }
            pool_id = std::stoull(name.substr(0, dot));
            pg_id = std::stoull(name.substr(dot + 1));
        } catch (const std::logic_error&) {
            state->done->complete(-EINVAL);
            return;
        }

        auto objects = state->objects.extract(name);
        auto* next_state = state.release();
        next_state->manager->load_partition(next_state->shard, pool_id, pg_id,
          {entry.mapped(), objects.empty() ? object_store::container{} : std::move(objects.mapped())},
          next, next_state);
    }
};

void pg_lifecycle::recover(pg_recovery& recovery, utils::complete_fun done) {
    const auto count = _shard.count();
    if (!count) {
        done(nullptr, 0);
        return;
    }

    if (!begin_lifecycle()) return done(nullptr, -ESHUTDOWN);
    auto completed = [self = shared_from_this(), done = std::move(done)](void* arg, int rc) {
        done(arg, rc);
        self->finish_lifecycle();
    };
    auto* origin = new utils::switch_core_context{std::move(completed), nullptr, spdk_get_thread(), 0};
    auto* complete = new utils::multi_complete(count, count, utils::switch_core_func, origin);
    for (uint32_t shard = 0; shard < count; ++shard) {
        auto state = std::make_unique<recovery_shard>(recovery_shard{
          this, shard, std::move(recovery._partitions[shard]), std::move(recovery._objects[shard]), complete});
        auto rc = _shard.invoke_on(shard, [state = std::move(state)]() mutable {
            recovery_shard::next(state.release(), 0);
        });
        if (rc != 0) complete->complete(rc);
    }
}
