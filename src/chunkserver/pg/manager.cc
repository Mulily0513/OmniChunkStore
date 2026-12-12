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

#include "pg/types.h"
#include "pg/manager.h"
#include <boost/property_tree/ptree.hpp>
#include "pg/mutable/pg.h"
#include "pg/mutable/raftgroup/raft.h"
#include "pg/immutable/pg.h"
#include "observability/metrics.h"

#include <chrono>
#include <cstdlib>
#include <string_view>
#include <type_traits>
#include "spdk/env.h"
#include "spdk/log.h"
#include "localstore/core/blob_manager.h"
#include "localstore/objectstore/blob_recovery.h"
#include "pg/blob_recovery.h"
#include "pg/blob_types.h"
#include "pg/mutable/runtime.h"
#include "error.h"

SPDK_LOG_REGISTER_COMPONENT(osd)

pg_manager::timing pg_manager::read_timing(const boost::property_tree::ptree& settings) {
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

pg_manager::pg_manager(int node_id, std::shared_ptr<connect_cache> connections,
                       int heartbeat_msec, int lease_msec, int election_msec,
                       std::vector<std::shared_ptr<runtime::memory::dma_buffer_pool>> payload_pools)
  : _mutable(std::make_unique<mutable_runtime>(node_id, connections, heartbeat_msec, lease_msec, election_msec))
  , _connections(std::move(connections))
  , _payload_pools(std::move(payload_pools))
  , _node_id(node_id)
  , _shard(core_sharded::get_core_sharded())
  , _shard_cores(core_sharded::get_shard_cores()) {
    _instances.resize(_shard_cores.size());
}
pg_manager::~pg_manager() = default;
pg_manager::instance* pg_manager::find_pg(routed_shard shard, uint64_t pool, uint64_t id) {
    auto& registry = _instances.at(shard);
    const auto it = registry.find(pg_key{pool, id});
    return it == registry.end() || it->second.deleting || it->second.generation != shard.generation
      ? nullptr : &it->second.pg;
}

std::shared_ptr<raft_server_t> pg_manager::find_peer_raft(routed_shard shard, uint64_t pool, uint64_t id) {
    if (!find_pg(shard, pool, id)) return nullptr;
    return _mutable->find_raft(shard, pool, id);
}

std::shared_ptr<mutable_pg> pg_manager::get_mutable_pg(routed_shard shard, uint64_t pool, uint64_t id) {
    auto* pg = find_pg(shard, pool, id);
    auto* entry = pg ? std::get_if<std::shared_ptr<mutable_pg>>(pg) : nullptr;
    return entry ? *entry : nullptr;
}

std::shared_ptr<immutable::pg> pg_manager::get_immutable_pg(routed_shard shard, uint64_t pool, uint64_t id) {
    auto* pg = find_pg(shard, pool, id);
    auto* entry = pg ? std::get_if<std::shared_ptr<immutable::pg>>(pg) : nullptr;
    return entry ? *entry : nullptr;
}

void pg_manager::load_pgs_map(std::map<uint64_t, std::vector<pg::pg_info_type>>& pools) {
    // Called after all recovery operations complete and before RPC listeners start.
    for (const auto& shard : _instances) {
        for (const auto& [key, entry] : shard) {
            if (auto* pg = std::get_if<std::shared_ptr<mutable_pg>>(&entry.pg)) {
                pools[key.first].push_back((*pg)->recovery_info());
            } else if (std::holds_alternative<std::shared_ptr<immutable::pg>>(entry.pg)) {
                pools[key.first].push_back({.pg_id = key.second, .active = false});
            }
        }
    }
}

bool pg_manager::publish_route(uint64_t pool, uint64_t pg, const std::function<bool(route&)>& update) {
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

int pg_manager::reserve_pg_shard(uint64_t pool, uint64_t pg, uint32_t shard, int64_t revision, bool& existing) {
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

int pg_manager::add_pg_shard(uint64_t pool, uint64_t pg, uint32_t shard, int64_t revision) {
    publish_route(pool, pg, [&](route& value) {
        if (!value.creating || !value.location || value.location->_shard != shard) return false;
        value.location->_revision = revision;
        value.creating = false;
        return true;
    });
    return 0;
}

int pg_manager::remove_pg_shard(uint64_t pool, uint64_t pg) {
    return publish_route(pool, pg, [](route& value) {
        if (!value.location) return false;
        value = {};
        return true;
    }) ? 0 : -ENOENT;
}

bool pg_manager::get_pg_shard(uint64_t pool, uint64_t pg, routed_shard& shard) {
    auto snapshot = std::atomic_load_explicit(&_routes[bucket_index(pool, pg)], std::memory_order_acquire);
    if (!snapshot) return false;
    const auto entry = snapshot->find({pool, pg});
    if (entry == snapshot->end() || (entry->second.creating || entry->second.deleting || entry->second.quarantined)) return false;
    shard = {entry->second.location->_shard, entry->second.generation};
    return true;
}

uint64_t pg_manager::generation(uint64_t pool, uint64_t pg) const {
    const auto bucket = std::atomic_load_explicit(&_routes[bucket_index(pool, pg)], std::memory_order_acquire);
    return bucket->at({pool, pg}).generation;
}

void pg_manager::create_pg(
        uint64_t pool_id, uint64_t pg_id, std::vector<pg::osd_info_t> osds,
        uint32_t shard_id, int64_t, pm_complete cb_fn, void* arg, bool immutable, int32_t min_copy) {
    const auto name = pg_key{pool_id, pg_id};
    auto& registry = _instances[shard_id];
    if (const auto it = registry.find(name); it != registry.end()) {
        if (it->second.deleting || std::holds_alternative<std::monostate>(it->second.pg)) return cb_fn(arg, -EBUSY);
        auto* existing = std::get_if<std::shared_ptr<immutable::pg>>(&it->second.pg);
        if (immutable != bool(existing)) return cb_fn(arg, -EINVAL);
        if (existing && !(*existing)->matches(osds)) {
            (*existing)->freeze();
            return cb_fn(arg, -ENOTSUP);
        }
        if (existing && (*existing)->config().requires_decision_raft() &&
            !(*existing)->uses_decision_raft()) {
            if (!it->second.resume_decision_bootstrap) return cb_fn(arg, -EIO);
            auto instance = *existing;
            auto* bootstrap_log = it->second.bootstrap_log;
            it->second.bootstrap_log = nullptr;
            it->second.resume_decision_bootstrap = false;
            it->second.pg = std::monostate{};
            _mutable->create_decision(shard_id, pool_id, pg_id, std::move(osds), instance,
              [this, shard_id, name, instance, cb_fn = std::move(cb_fn)](void* arg, int result) {
                  if (result) instance->freeze();
                  _instances[shard_id].at(name).pg = instance;
                  cb_fn(arg, result);
              }, arg, bootstrap_log);
            return;
        }
        return cb_fn(arg, 0);
    }

    registry.emplace(name, registry_entry{.generation = generation(pool_id, pg_id)});
    auto complete = [this, shard_id, name, cb_fn = std::move(cb_fn), arg](int rc, auto created) {
        auto& registry = _instances[shard_id];
        if (created) registry.at(name).pg = std::move(created);
        else registry.erase(name);
        cb_fn(arg, rc);
    };
    if (immutable) {
        auto payload_pool = shard_id < _payload_pools.size() ? _payload_pools[shard_id] : nullptr;
        immutable::create(_node_id, shard_id, pool_id, pg_id, osds, _connections,
          std::move(payload_pool), [this, shard_id, pool_id, pg_id, peers = osds,
                                   complete = std::move(complete)](int rc, std::shared_ptr<immutable::pg> instance) mutable {
              if (rc) return complete(rc, std::move(instance));
              _mutable->create_decision(shard_id, pool_id, pg_id, std::move(peers), instance,
                [instance, complete = std::move(complete)](void*, int result) mutable {
                    if (result) instance->freeze();
                    complete(result, std::move(instance));
                }, nullptr);
          }, true, min_copy);
    } else {
        _mutable->create(shard_id, pool_id, pg_id, std::move(osds), _events, std::move(complete));
    }
}

int pg_manager::osd_state_is_not_active(){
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

bool pg_manager::begin_lifecycle() {
    std::lock_guard lock(_lifecycle_mutex);
    if (_state.load() == osd_state::OSD_DOWN) return false;
    ++_lifecycle_operations;
    return true;
}

void pg_manager::finish_lifecycle() {
    bool stop_now;
    {
        std::lock_guard lock(_lifecycle_mutex);
        stop_now = --_lifecycle_operations == 0 && !_stop_waiters.empty();
    }
    if (stop_now) {
        stop_shards([self = shared_from_this()](void*, int rc) { self->complete_stop(rc); }, nullptr);
    }
}

void pg_manager::start(utils::context* complete, std::shared_ptr<const pg_event_handlers> events) {
    if (!begin_lifecycle()) return complete->complete(-ESHUTDOWN);
    _events = std::move(events);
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

void pg_manager::stop_instances(uint64_t shard_id, utils::complete_fun fun, void* arg) {
    auto& registry = _instances[shard_id];
    if (registry.empty()) return fun(arg, 0);

    struct stop_batch {
        std::vector<instance> pgs;
        size_t remaining{};
        int error{};
        utils::complete_fun done;
        void* arg{};
        bool starting{true};
        bool finish_pending{};

        void complete(int rc) {
            if (rc && !error) error = rc;
            if (--remaining != 0) return;
            if (starting) {
                finish_pending = true;
                return;
            }
            finish();
        }

        void finish() {
            pgs.clear(); // Destroy stopped PGs on their owning Shard thread.
            auto callback = std::move(done);
            callback(arg, error);
        }
    };

    auto batch = std::make_shared<stop_batch>();
    batch->done = std::move(fun);
    batch->arg = arg;
    batch->pgs.reserve(registry.size());
    for (auto& [_, entry] : registry) batch->pgs.push_back(std::move(entry.pg));
    registry.clear();
    batch->remaining = batch->pgs.size();

    for (auto& instance : batch->pgs) {
        std::visit([batch](auto& pg) {
            using pg_type = std::decay_t<decltype(pg)>;
            if constexpr (std::is_same_v<pg_type, std::monostate>) batch->complete(-EBUSY);
            else pg->stop([batch](int rc) { batch->complete(rc); });
        }, instance);
    }
    batch->starting = false;
    if (batch->finish_pending) batch->finish();
}

void pg_manager::stop(utils::complete_fun fun, void* arg) {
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

void pg_manager::complete_stop(int rc) {
    std::vector<std::function<void(int)>> waiters;
    {
        std::lock_guard lock(_lifecycle_mutex);
        _stop_result = rc;
        waiters.swap(_stop_waiters);
    }
    for (auto& done : waiters) done(rc);
}

void pg_manager::stop_shards(utils::complete_fun fun, void* arg) {
    uint64_t shard_id = 0;
    auto shard_num = _instances.size();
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

                stop_instances(shard_id, utils::complete_done, complete);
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
    pg_manager* pm;
    /*
     1 means create PG
     0 means delete PG
     2 means activate PG
    */
    int op;
    bool irreversible{};
    bool existing{};
    std::shared_ptr<pg_manager> lifecycle;
};

void pg_manager::partition_op_done(void* arg){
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

int pg_manager::create_partition(
        uint64_t pool_id, uint64_t pg_id, uint32_t core_index, std::vector<pg::osd_info_t>&& osds,
        int64_t revision_id, pm_complete&& cb_fn, void *arg, bool immutable, int32_t min_copy){
    int state = osd_state_is_not_active();
    if(state != 0){
        cb_fn(arg, state);
        return state;
    }

    auto shard_id = core_index;
    if (shard_id >= _instances.size()) {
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
      [this, pool_id, pg_id, osds = std::move(osds), revision_id, shard_id, ctx, immutable, min_copy, create_pg_done = std::move(create_pg_done)](){
        SPDK_INFOLOG(osd, "create pg in core %u  shard_id %u pool_id %lu pg_id %lu \n",
            spdk_env_get_current_core(), static_cast<uint32_t>(shard_id), pool_id, pg_id);
        create_pg(pool_id, pg_id, std::move(osds), shard_id, revision_id, std::move(create_pg_done), ctx, immutable, min_copy);
      });
    if (rc) {
        ctx->perrno = rc;
        partition_op_done(ctx);
    }
    return rc;
}

void pg_manager::load_pg(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id, struct spdk_blob* blob,
                            spdk_blob* decision_log, object_store::container objects, pm_complete cb_fn, void *arg){
    const void* type = nullptr;
    size_t length = 0;
    blob_type blob_kind{};
    if (!spdk_blob_get_xattr_value(blob, "type", &type, &length) && length == sizeof(blob_kind))
        std::memcpy(&blob_kind, type, length);
    if (blob_kind == blob_type::immutable_pg) {
        std::shared_ptr<immutable::pg> instance;
        auto payload_pool = shard_id < _payload_pools.size() ? _payload_pools[shard_id] : nullptr;
        int rc = immutable::restore(_node_id, shard_id, pool_id, pg_id, blob, std::move(objects),
                                    _connections, std::move(payload_pool), &instance);
        if (rc) return cb_fn(arg, rc);
        const auto* fault = std::getenv("OMNISTORE_TEST_DECISION_BOOTSTRAP_CRASH");
        if (fault && std::string_view(fault) == "hide-active-log" && decision_log &&
            instance->config().requires_decision_raft() && !instance->config().decision_bootstrap_pending()) {
            SPDK_ERRLOG("Decision bootstrap test hiding active log for PG %lu.%lu\n", pool_id, pg_id);
            decision_log = nullptr;
        }
        if (instance->has_legacy_migration_fence() && decision_log &&
            !_mutable->has_decision_membership(shard_id, pool_id, pg_id)) {
            _instances[shard_id].emplace(pg_key{pool_id, pg_id},
              registry_entry{instance, false, generation(pool_id, pg_id), true, decision_log});
            return cb_fn(arg, 0);
        }
        if (instance->config().requires_decision_raft() &&
            instance->config().decision_bootstrap_pending() &&
            (!decision_log || !_mutable->has_decision_membership(shard_id, pool_id, pg_id))) {
            instance->freeze();
            _instances[shard_id].emplace(pg_key{pool_id, pg_id},
              registry_entry{instance, false, generation(pool_id, pg_id), true, decision_log});
            return cb_fn(arg, 0);
        }
        auto publish = [this, shard_id, pool_id, pg_id, instance,
                        cb_fn = std::move(cb_fn)](void* arg, int result) {
            if (result) {
                return instance->stop([cb_fn, arg, result](int cleanup_rc) {
                    if (cleanup_rc) SPDK_ERRLOG("Immutable PG recovery cleanup failed: %d\n", cleanup_rc);
                    cb_fn(arg, result);
                });
            }
            _instances[shard_id].emplace(pg_key{pool_id, pg_id},
              registry_entry{instance, false, generation(pool_id, pg_id)});
            cb_fn(arg, 0);
        };
        if (!decision_log)
            return publish(arg, instance->config().requires_decision_raft() ? -EUCLEAN : 0);
        return _mutable->load_decision(shard_id, pool_id, pg_id, decision_log, instance,
                                      std::move(publish), arg, instance->has_legacy_migration_fence());
    }
    if (decision_log) return cb_fn(arg, -EUCLEAN);
    _mutable->restore(shard_id, pool_id, pg_id, blob, std::move(objects), _events,
      [this, shard_id, pool_id, pg_id, cb_fn = std::move(cb_fn), arg](int rc, std::shared_ptr<mutable_pg> instance) {
        if (!rc) _instances[shard_id].emplace(pg_key{pool_id, pg_id}, registry_entry{std::move(instance), false, generation(pool_id, pg_id)});
        cb_fn(arg, rc);
      });
}

int pg_manager::load_partition(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id, struct spdk_blob* blob,
                            spdk_blob* decision_log, object_store::container objects, pm_complete&& cb_fn, void *arg){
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
      [this, pool_id, pg_id, blob, decision_log, shard_id, ctx, load_pg_done = std::move(load_pg_done), objects = std::move(objects)](){
        SPDK_INFOLOG(osd, "load pg in core %u  shard_id %u pg %lu.%lu \n",
            spdk_env_get_current_core(), static_cast<uint32_t>(shard_id), pool_id, pg_id);
        load_pg(shard_id, pool_id, pg_id, blob, decision_log, std::move(objects), std::move(load_pg_done), ctx);
    });
    if (rc) {
        ctx->perrno = rc;
        partition_op_done(ctx);
    }
    return rc;
}

void pg_manager::delete_pg(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, pm_complete cb_fn, void *arg, bool& irreversible){
    if (auto instance = get_immutable_pg({shard_id, generation(pool_id, pg_id)}, pool_id, pg_id)) {
        instance->freeze();
        cb_fn(arg, -ENOTSUP); // Destructive pool removal needs a retired-configuration barrier.
        return;
    }
    const auto name = pg_key{pool_id, pg_id};
    auto& registry = _instances[shard_id];
    auto entry = registry.find(name);
    if (entry == registry.end()) return cb_fn(arg, 0);
    if (std::holds_alternative<std::monostate>(entry->second.pg)) return cb_fn(arg, -EBUSY);
    auto instance = std::get<std::shared_ptr<mutable_pg>>(entry->second.pg);
    // Raft shutdown is irreversible even if deletion of its log fails.
    irreversible = true;
    entry->second.deleting = true;
    _mutable->erase(shard_id, pool_id, pg_id, std::move(instance),
      [this, name, shard_id, cb_fn = std::move(cb_fn)](void* arg, int rc) {
        auto& registry = _instances[shard_id];
        if (!rc) registry.erase(name);
        cb_fn(arg, rc);
      }, arg);
}

int pg_manager::delete_partition(uint64_t pool_id, uint64_t pg_id, pm_complete&& cb_fn, void *arg){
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
      [this, pool_id, pg_id, shard_id, ctx, delete_pg_done = std::move(delete_pg_done)](){
        SPDK_INFOLOG(osd, "delete pg in core %u shard_id %u pool_id %lu pg_id %lu \n",
            spdk_env_get_current_core(), static_cast<uint32_t>(shard_id), pool_id, pg_id);
        delete_pg(pool_id, pg_id, shard_id, std::move(delete_pg_done), ctx, ctx->irreversible);
      });
    if (rc) {
        ctx->perrno = rc;
        partition_op_done(ctx);
    }
    return rc;
}

void pg_manager::active_pg(uint64_t pool_id, uint64_t pg_id, routed_shard shard_id, pm_complete cb_fn, void *arg){
    if (auto instance = get_immutable_pg(shard_id, pool_id, pg_id)) {
        if (instance->config().requires_decision_raft() && !instance->uses_decision_raft())
            return cb_fn(arg, -EAGAIN);
        if (auto raft = find_peer_raft(shard_id, pool_id, pg_id)) raft->active_raft();
        cb_fn(arg, 0);
        return;
    }
    auto pg = get_mutable_pg(shard_id, pool_id, pg_id);
    if (!pg) return cb_fn(arg, err::PG_NOT_FOUND);
    pg->activate();
    cb_fn(arg, 0);
}

int pg_manager::active_partition(uint64_t pool_id, uint64_t pg_id, pm_complete&& cb_fn, void *arg) {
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
        active_pg(pool_id, pg_id, shard_id, std::move(activate_pg_done), ctx);
      });
    if (rc) {
        ctx->perrno = rc;
        partition_op_done(ctx);
    }
    return rc;
}

int pg_manager::refresh_pg_peer_endpoints(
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
       cb_fn, arg]() mutable {
          if (auto instance = get_immutable_pg(target, pool_id, pg_id)) {
              auto raft = find_peer_raft(target, pool_id, pg_id);
              if (!instance->matches(osds)) {
                  instance->freeze();
                  if (!raft) return cb_fn(arg, -ENOTSUP);
                  return raft->stop([cb_fn, arg](void*, int rc) {
                      cb_fn(arg, rc ? rc : -ENOTSUP);
                  }, nullptr);
              }
              if (instance->config().decision_bootstrap_pending() && !instance->uses_decision_raft())
                  return create_pg(pool_id, pg_id, std::move(osds), target.shard, 0,
                                   std::move(cb_fn), arg, true);
              if (raft) raft->refresh_node_endpoints(osds, target.shard);
              cb_fn(arg, 0);
              return;
          }
          auto pg = get_mutable_pg(target, pool_id, pg_id);
          if (!pg) return cb_fn(arg, err::PG_NOT_FOUND);
          pg->refresh_endpoints(osds);
          cb_fn(arg, 0);
      });
    if (rc) cb_fn(arg, rc);
    return rc;
}


int pg_manager::change_pg_membership(uint64_t pool_id, uint64_t pg_id, std::vector<pg::osd_info_t> new_osds, utils::context* complete){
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
      [this, pool_id, pg_id, shard_id, new_osds = std::move(new_osds), complete]() mutable{
        SPDK_INFOLOG(osd, "change pg membership in core %u shard_id %u pool_id %lu pg_id %lu \n",
            spdk_env_get_current_core(), static_cast<uint32_t>(shard_id), pool_id, pg_id);
        if (auto instance = get_immutable_pg(shard_id, pool_id, pg_id)) {
            instance->freeze();
            if (auto raft = find_peer_raft(shard_id, pool_id, pg_id)) {
                return raft->stop([complete](void*, int rc) {
                    if (complete) complete->complete(rc ? rc : -ENOTSUP);
                }, nullptr);
            }
            if (complete) complete->complete(-ENOTSUP);
            return;
        }
        if (auto pg = get_mutable_pg(shard_id, pool_id, pg_id)) {
            pg->change_membership(new_osds, complete);
        } else if (complete) {
            complete->complete(err::PG_NOT_FOUND);
        }
      });
    if (rc && complete) complete->complete(rc);
    return rc;
}

blob_scan_handlers pg_recovery::scan_handlers(uint32_t shards) {
    _partitions = std::vector<partition_index>(shards);
    _decision_logs = std::vector<partition_index>(shards);
    _objects = std::vector<localstore::object_blob_index>(shards);
    blob_scan_handlers handlers;
    localstore::register_object_blob_recovery(handlers, _objects);
    auto index_partition = [](std::vector<partition_index>& index) {
      return blob_scan_handler{true, [&index](uint32_t shard, spdk_blob* blob) {
        auto attrs = log_xattr::parse_xattr(blob);
        if (!attrs || attrs->shard_id != shard) {
            SPDK_ERRLOG("invalid PG metadata for blob %lu in shard %u\n", spdk_blob_get_id(blob), shard);
            return -EINVAL;
        }
        const auto [existing, inserted] = index[shard].try_emplace(std::move(attrs->pg), blob);
        if (!inserted) {
            SPDK_ERRLOG("duplicate PG partition %s in shard %u: blobs %lu and %lu\n",
              existing->first.c_str(), shard, spdk_blob_get_id(existing->second), spdk_blob_get_id(blob));
            return -EINVAL;
        }
        return 0;
      }};
    };
    handlers.emplace(blob_type::log, index_partition(_partitions));
    handlers.emplace(blob_type::immutable_pg, index_partition(_partitions));
    handlers.emplace(blob_type::immutable_decision_log, index_partition(_decision_logs));
    return handlers;
}

template<typename request_type, typename reply_type>
void pg_manager::dispatch(const request_type* request, reply_type* response, google::protobuf::Closure* done,
                         google::protobuf::RpcController* controller){
    const char* operation = "control";
    if constexpr (std::is_same_v<request_type, osd::write_request>) {
        operation = "write";
    } else if constexpr (std::is_same_v<request_type, osd::read_request>) {
        operation = "read";
    } else if constexpr (std::is_same_v<request_type, osd::delete_request>) {
        operation = "delete";
    }
    const auto dispatch_started = std::chrono::steady_clock::now();
    const auto observe_dispatch = [operation, dispatch_started](int result) {
        const auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - dispatch_started).count();
        observability::observe_stage(operation, "rpc_dispatch", elapsed_us, result);
    };
    // Admission/queue intervals end BEFORE the handler runs. rpc_dispatch
    // also includes synchronous work in the handler, so it is not queue time.
    const auto observe_admission = [operation, request](const char* stage,
        std::chrono::steady_clock::time_point started, int result) {
        const auto us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - started).count();
        observability::observe_stage(operation, stage, us, result);
        if constexpr (std::is_same_v<request_type, osd::read_request>) {
            observability::observe_object_stage(operation, stage, request->length(), us, result);
        }
    };

    auto pool_id = request->pool_id();
    auto pg_id = request->pg_id();
    routed_shard shard_id;

    const bool found = get_pg_shard(pool_id, pg_id, shard_id);
    observe_admission("pg_lookup", dispatch_started, found ? 0 : err::PG_NOT_FOUND);
    if(!found){
        SPDK_WARNLOG("not find pg %lu.%lu\n", request->pool_id(), request->pg_id());
        response->set_state(err::PG_NOT_FOUND);
        observe_dispatch(err::PG_NOT_FOUND);
        done->Run();
        return;
    }

    const auto queued_at = std::chrono::steady_clock::now();
    auto dispatch_rc = _shard.invoke_on(
      shard_id,
      [this, request, response, done, shard_id, observe_dispatch, observe_admission, queued_at, controller](){
        observe_admission("rpc_queue_wait", queued_at, 0);
        auto* entry = find_pg(shard_id, request->pool_id(), request->pg_id());
        auto* immutable_ptr = entry ? std::get_if<std::shared_ptr<immutable::pg>>(entry) : nullptr;
        if (immutable_ptr) {
            auto immutable = *immutable_ptr;
            if constexpr (std::is_same_v<request_type, osd::read_request>) {
                immutable->read(request, response, done, controller);
            } else if constexpr (std::is_same_v<request_type, osd::delete_request>) {
                immutable->begin_delete(request->object_name(), [response, done, observe_dispatch](int rc) {
                    response->set_state(rc); observe_dispatch(rc); done->Run();
                });
                return;
            } else {
                response->set_state(-ENOTSUP);
                observe_dispatch(-ENOTSUP);
                done->Run();
                return;
            }
            observe_dispatch(0);
            return;
        }
        auto* mutable_ptr = entry ? std::get_if<std::shared_ptr<mutable_pg>>(entry) : nullptr;
        auto pg = mutable_ptr ? *mutable_ptr : nullptr;
        if(!pg){
            SPDK_WARNLOG("not find pg %lu.%lu\n", request->pool_id(), request->pg_id());
            response->set_state(err::PG_NOT_FOUND);
            observe_dispatch(err::PG_NOT_FOUND);
            done->Run();
            return;
        }
        auto err_num = pg->request_status();
        if(err_num != err::E_SUCCESS){
            SPDK_WARNLOG("hand osd request for pg %lu.%lu in node %d failed: %s\n",
                               request->pool_id(), request->pg_id(), _node_id, err::string_status(err_num));
            response->set_state(err_num);
            observe_dispatch(err_num);
            done->Run();
            return;
        }

        if constexpr (std::is_same_v<request_type, osd::put_request>) {
            response->set_state(-ENOTSUP); done->Run();
        } else {
            pg->process(request, response, done);
        }
        observe_dispatch(0);
      });
    if (dispatch_rc != 0) {
        SPDK_ERRLOG("failed to dispatch OSD request for pg %lu.%lu to shard %u: rc=%d\n",
                    request->pool_id(), request->pg_id(), static_cast<uint32_t>(shard_id), dispatch_rc);
        response->set_state(err::OSD_DOWN);
        observe_dispatch(dispatch_rc);
        done->Run();
    }
}

void pg_manager::process(const osd::write_request* request, osd::write_reply* response,
                         google::protobuf::Closure* done) {
    dispatch(request, response, done);
}

void pg_manager::process(const osd::put_request* request, osd::write_reply* response,
                         google::protobuf::Closure* done) {
    dispatch(request, response, done);
}

void pg_manager::process(const osd::read_request* request, osd::read_reply* response,
                         google::protobuf::Closure* done,
                         google::protobuf::RpcController* controller) {
    dispatch(request, response, done, controller);
}

void pg_manager::process(const osd::delete_request* request, osd::delete_reply* response,
                         google::protobuf::Closure* done) {
    dispatch(request, response, done);
}

void pg_manager::process(const osd::add_node_request* request, osd::add_node_response* response,
                         google::protobuf::Closure* done) {
    dispatch(request, response, done);
}

void pg_manager::process(const osd::remove_node_request* request, osd::remove_node_response* response,
                         google::protobuf::Closure* done) {
    dispatch(request, response, done);
}

void pg_manager::process(const osd::change_nodes_request* request, osd::change_nodes_response* response,
                         google::protobuf::Closure* done) {
    dispatch(request, response, done);
}

void pg_manager::stat(const uint64_t pool_id,
                               const uint64_t pg_id,
                               const std::string& object_name,
                               stat_complete done) {
    routed_shard shard_id{};
    if (!get_pg_shard(pool_id, pg_id, shard_id)) {
        done(err::PG_NOT_FOUND, 0);
        return;
    }

    auto done_holder = std::make_shared<stat_complete>(std::move(done));
    auto dispatch_rc = _shard.invoke_on(
      shard_id,
      [this, pool_id, pg_id, object_name, done_holder, shard_id]() mutable {
        auto& done = *done_holder;
        auto* entry = find_pg(shard_id, pool_id, pg_id);
        if (!entry) return done(err::PG_NOT_FOUND, 0);
        uint32_t size{};
        if (auto* pg = std::get_if<std::shared_ptr<immutable::pg>>(entry)) {
            const auto rc = (*pg)->stat(object_name, &size);
            return done(rc, size);
        }
        if (auto* pg = std::get_if<std::shared_ptr<mutable_pg>>(entry)) {
            auto rc = (*pg)->request_status();
            if (!rc) rc = (*pg)->stat(object_name, &size);
            return done(rc, size);
        }
        done(err::PG_NOT_FOUND, 0);
      });
    if (dispatch_rc != 0) {
        SPDK_ERRLOG("failed to dispatch stat for pg %lu.%lu to shard %u: rc=%d\n",
                    pool_id, pg_id, static_cast<uint32_t>(shard_id), dispatch_rc);
        (*done_holder)(err::OSD_DOWN, 0);
    }
}

void pg_manager::list(const uint64_t pool_id,
                               const uint64_t pg_id,
                               const std::string& prefix,
                               const std::string& marker,
                               const uint32_t limit,
                               list_complete done) {
    routed_shard shard_id{};
    if (!get_pg_shard(pool_id, pg_id, shard_id)) {
        done(err::PG_NOT_FOUND, {}, false);
        return;
    }

    auto done_holder = std::make_shared<list_complete>(std::move(done));
    auto dispatch_rc = _shard.invoke_on(
      shard_id,
      [this, pool_id, pg_id, prefix, marker, limit,
       done_holder, shard_id]() mutable {
        auto& done = *done_holder;
        auto* entry = find_pg(shard_id, pool_id, pg_id);
        if (!entry) return done(err::PG_NOT_FOUND, {}, false);
        bool more{};
        std::vector<list_entry> objects;
        int rc = err::PG_NOT_FOUND;
        if (auto* pg = std::get_if<std::shared_ptr<immutable::pg>>(entry)) {
            rc = (*pg)->list(prefix, marker, limit, &objects, &more);
        } else if (auto* pg = std::get_if<std::shared_ptr<mutable_pg>>(entry)) {
            rc = (*pg)->request_status();
            if (!rc) rc = (*pg)->list(prefix, marker, limit, &objects, &more);
            if (rc) return done(rc, {}, false);
        }
        done(rc, std::move(objects), more);
      });
    if (dispatch_rc != 0) {
        SPDK_ERRLOG("failed to dispatch list for pg %lu.%lu to shard %u: rc=%d\n",
                    pool_id, pg_id, static_cast<uint32_t>(shard_id), dispatch_rc);
        (*done_holder)(err::OSD_DOWN, {}, false);
    }
}

void pg_manager::process(const osd::immutable_replica_request* request,
                         osd::write_reply* response, google::protobuf::Closure* done) {
    routed_shard shard{};
    if (!get_pg_shard(request->pool_id(), request->pg_id(), shard)) {
        response->set_state(-EAGAIN); done->Run(); return;
    }
    int rc = _shard.invoke_on(shard, [this, request, response, done, shard]() {
        auto instance = get_immutable_pg(shard, request->pool_id(), request->pg_id());
        if (!instance) { response->set_state(-ENOTSUP); done->Run(); return; }
        auto complete = [instance, response, done](int rc) {
            response->set_state(rc); done->Run();
        };
        if (request->phase() == osd::immutable_replica_request::DECISION_COMMIT ||
            request->phase() == osd::immutable_replica_request::DECISION_VALIDATE_READ ||
            request->phase() == osd::immutable_replica_request::DECISION_RESERVE ||
            request->phase() == osd::immutable_replica_request::DECISION_PUBLISH_MEMBER ||
            request->phase() == osd::immutable_replica_request::DECISION_REMOVE_MEMBER) {
            auto raft = find_peer_raft(shard, request->pool_id(), request->pg_id());
            return instance->decide(*request, std::move(raft), std::move(complete));
        }
        instance->replica(request, std::move(complete));
    });
    if (rc) { response->set_state(rc); done->Run(); }
}

namespace {

class ring_write_done : public google::protobuf::Closure {
public:
    ring_write_done(std::unique_ptr<osd::write_request> request, google::protobuf::Closure* done)
      : _request(std::move(request))
      , _done(done) {}

    void Run() override {
        _done->Run();
        delete this;
    }

private:
    std::unique_ptr<osd::write_request> _request{};
    google::protobuf::Closure* _done{nullptr};
};

} // namespace

void pg_manager::process(
  std::unique_ptr<osd::write_request> request,
  osd::write_reply* response,
  google::protobuf::Closure* done) {
    auto pool_id = request->pool_id();
    auto pg_id = request->pg_id();
    routed_shard shard_id;

    if(!get_pg_shard(pool_id, pg_id, shard_id)){
        SPDK_WARNLOG("not find pg %lu.%lu\n", request->pool_id(), request->pg_id());
        response->set_state(err::PG_NOT_FOUND);
        done->Run();
        return;
    }

    const auto dispatch_rc = _shard.invoke_on(
      shard_id,
      [this, request = std::move(request), response, done, shard_id]() mutable {
        auto pg = get_mutable_pg(shard_id, request->pool_id(), request->pg_id());
        if(!pg){
            SPDK_WARNLOG("not find pg %lu.%lu\n", request->pool_id(), request->pg_id());
            response->set_state(err::PG_NOT_FOUND);
            done->Run();
            return;
        }
        auto err_num = pg->request_status();
        if(err_num != err::E_SUCCESS){
            SPDK_WARNLOG("hand osd request for pg %lu.%lu in node %d failed: %s\n",
                               request->pool_id(), request->pg_id(), _node_id, err::string_status(err_num));
            response->set_state(err_num);
            done->Run();
            return;
        }

        auto* request_ptr = request.get();
        auto* ring_done = new ring_write_done(std::move(request), done);
        pg->process(request_ptr, response, ring_done);
      });
    if (dispatch_rc != 0) {
        response->set_state(err::OSD_DOWN);
        done->Run();
    }
}


bool pg_manager::contains(uint64_t pool_id, uint64_t pg_id) {
    routed_shard shard{};
    return get_pg_shard(pool_id, pg_id, shard);
}

void pg_manager::locate_leader(uint64_t pool_id, uint64_t pg_id,
                               std::function<void(leader_location)> done) {
    routed_shard shard{};
    if (!get_pg_shard(pool_id, pg_id, shard)) return done({err::PG_NOT_FOUND});
    const auto rc = _shard.invoke_on(shard, [this, shard, pool_id, pg_id, done] {
        auto* entry = find_pg(shard, pool_id, pg_id);
        if (!entry) return done({err::PG_NOT_FOUND});
        if (auto* pg = std::get_if<std::shared_ptr<immutable::pg>>(entry)) {
            if ((*pg)->uses_decision_raft()) {
                const auto raft = find_peer_raft(shard, pool_id, pg_id);
                const auto leader = raft ? raft->raft_get_current_leader() : -1;
                if (leader <= 0) return done({err::PG_LEADER_UNAVAILABLE});
                return done({0, leader, shard, true, true});
            }
            auto state = (*pg)->status();
            if (state == err::PG_NOT_LEADER) state = 0;
            return done({state, (*pg)->primary(), shard, true});
        }
        if (auto* pg = std::get_if<std::shared_ptr<mutable_pg>>(entry)) {
            return done({0, (*pg)->leader_id(), shard});
        }
        done({err::PG_NOT_FOUND});
    });
    if (rc) done({err::OSD_DOWN});
}

struct pg_manager::recovery_shard {
    pg_manager* manager;
    uint32_t shard;
    pg_recovery::partition_index partitions;
    pg_recovery::partition_index decision_logs;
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
        auto decision = state->decision_logs.extract(name);
        auto* next_state = state.release();
        next_state->manager->load_partition(next_state->shard, pool_id, pg_id, entry.mapped(),
          decision.empty() ? nullptr : decision.mapped(),
          objects.empty() ? object_store::container{} : std::move(objects.mapped()), next, next_state);
    }
};

void pg_manager::recover(pg_recovery& recovery, utils::complete_fun done) {
    for (size_t shard = 0; shard < recovery._decision_logs.size(); ++shard) {
        for (const auto& [name, blob] : recovery._decision_logs[shard]) {
            if (!recovery._partitions[shard].contains(name)) {
                SPDK_ERRLOG("Orphaned Immutable decision log blob %lu for PG %s on shard %zu\n",
                  spdk_blob_get_id(blob), name.c_str(), shard);
                return done(nullptr, -EUCLEAN);
            }
        }
    }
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
          this, shard, std::move(recovery._partitions[shard]), std::move(recovery._decision_logs[shard]), std::move(recovery._objects[shard]), complete});
        auto rc = _shard.invoke_on(shard, [state = std::move(state)]() mutable {
            recovery_shard::next(state.release(), 0);
        });
        if (rc != 0) complete->complete(rc);
    }
}

template<typename Request, typename Reply>
void pg_manager::dispatch_peer(const Request* request, Reply* response, google::protobuf::Closure* done) {
    auto fail = [this, request, response, done](int rc) {
        if constexpr (std::is_same_v<Reply, msg_requestvote_response_t>) {
            response->set_node_id(_node_id);
            response->set_vote_granted(0);
            response->set_prevote(request->prevote());
            response->set_term(0);
        } else if constexpr (std::is_same_v<Reply, msg_appendentries_response_t> ||
                             std::is_same_v<Reply, timeout_now_response>) {
            response->set_node_id(_node_id);
            response->set_success(rc);
        }
        done->Run();
    };
    routed_shard shard{};
    if (!get_pg_shard(request->pool_id(), request->pg_id(), shard)) return fail(err::PG_NOT_FOUND);
    const auto rc = _shard.invoke_on(shard, [this, shard, request, response, done, fail] {
        auto raft = find_peer_raft(shard, request->pool_id(), request->pg_id());
        if (!raft) return fail(err::PG_NOT_FOUND);
        if (const auto state = raft_state_to_errno(raft->raft_get_op_state()); state) return fail(state);
        raft->handle(request, response, done);
    });
    if (rc) fail(err::OSD_DOWN);
}

void pg_manager::process(const msg_appendentries_t* request, msg_appendentries_response_t* response,
                         google::protobuf::Closure* done) {
    dispatch_peer(request, response, done);
}

void pg_manager::process(const msg_requestvote_t* request, msg_requestvote_response_t* response,
                         google::protobuf::Closure* done) {
    dispatch_peer(request, response, done);
}

void pg_manager::process(const snapshot_check_request* request, snapshot_check_response* response,
                         google::protobuf::Closure* done) {
    dispatch_peer(request, response, done);
}

void pg_manager::process(const installsnapshot_request* request, installsnapshot_response* response,
                         google::protobuf::Closure* done) {
    dispatch_peer(request, response, done);
}

void pg_manager::process(const timeout_now_request* request, timeout_now_response* response,
                         google::protobuf::Closure* done) {
    dispatch_peer(request, response, done);
}

void pg_manager::process(const heartbeat_request* request, heartbeat_response* response,
                         google::protobuf::Closure* done) {
    if (request->heartbeats().empty()) return done->Run();

    struct heartbeat_batch final : utils::context {
        heartbeat_batch(int count, google::protobuf::Closure* done)
          : utils::context(false), pending(count + 1), done(done), messages(count), replies(count) {}
        std::atomic<int> pending;
        google::protobuf::Closure* done;
        std::vector<msg_appendentries_t> messages;
        std::vector<msg_appendentries_response_t*> replies;
        void finish(int) override {}
        void finish_del(int) override {
            if (pending.fetch_sub(1, std::memory_order_acq_rel) != 1) return;
            done->Run();
            delete this;
        }
    };
    auto* batch = new heartbeat_batch(request->heartbeats_size(), done);
    std::vector<std::vector<std::pair<int, routed_shard>>> routes(_shard_cores.size());
    auto reject = [id = _node_id, batch](int i, int rc) {
        batch->replies[i]->set_node_id(id);
        batch->replies[i]->set_success(rc);
        batch->complete(rc);
    };
    for (int i = 0; i < request->heartbeats_size(); ++i) {
        batch->replies[i] = response->add_meta();
        const auto& beat = request->heartbeats(i);
        routed_shard shard{};
        if (get_pg_shard(beat.pool_id(), beat.pg_id(), shard)) routes[shard].emplace_back(i, shard);
        else reject(i, err::PG_NOT_FOUND);
    }
    for (uint32_t shard = 0; shard < routes.size(); ++shard) {
        auto& indices = routes[shard];
        if (indices.empty()) continue;
        const auto rc = _shard.invoke_on(shard, [this, request, batch, indices, reject] {
            for (const auto& [i, target] : indices) {
                const auto& beat = request->heartbeats(i);
                auto raft = find_peer_raft(target, beat.pool_id(), beat.pg_id());
                const auto state = raft ? raft_state_to_errno(raft->raft_get_op_state()) : err::PG_NOT_FOUND;
                if (state) reject(i, state);
                else raft->handle_heartbeat(beat, batch->messages[i], batch->replies[i], batch);
            }
        });
        if (rc) for (const auto& [i, _] : indices) reject(i, err::OSD_DOWN);
    }
    batch->complete(0);
}
