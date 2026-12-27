#include "service/controlplane/pg_lifecycle.h"

#include "error.h"
#include "pg/blob_recovery.h"
#include "pg/blob_types.h"
#include "pg/immutable/pg.h"
#include "pg/mutable_runtime.h"
#include "spdk/env.h"
#include "spdk/log.h"
#include <boost/property_tree/ptree.hpp>
#include <charconv>
#include <cstring>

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

uint32_t pg_lifecycle::read_repair_interval_ms(const boost::property_tree::ptree& settings) {
    constexpr auto key = "immutable_repair_interval_ms";
    const auto value = settings.count(key) ? settings.get<int>(key) : int(pg::default_repair_interval_ms);
    if (value < 10 || value > 10000) {
        throw std::invalid_argument(std::string(key) + " must be in [10,10000] milliseconds");
    }
    return static_cast<uint32_t>(value);
}

pg_lifecycle::pg_lifecycle(int node_id, std::shared_ptr<connect_cache> connections,
                       int heartbeat_msec, int lease_msec, int election_msec,
                       std::vector<std::shared_ptr<runtime::memory::dma_buffer_pool>> payload_pools,
                       uint32_t repair_interval_ms)
  : _mutable(std::make_unique<mutable_runtime>(node_id, connections, heartbeat_msec, lease_msec, election_msec))
  , _shard(core_sharded::get_core_sharded())
  , _shard_cores(core_sharded::get_shard_cores()) {
    _managers.reserve(_shard_cores.size());
    _recovered_pgs.resize(_shard_cores.size());
    for (uint32_t shard = 0; shard < _shard_cores.size(); ++shard) {
        _managers.push_back(std::make_unique<pg_manager>(shard, _shard.thread_for_shard(shard), node_id,
            *_mutable, shard < payload_pools.size() ? std::move(payload_pools[shard]) : nullptr, connections,
            repair_interval_ms));
    }
}
pg_lifecycle::~pg_lifecycle() = default;

std::vector<pg_manager::recovery_map> pg_lifecycle::take_recovered_pgs() {
    require_owner();
    return std::move(_recovered_pgs);
}

void pg_lifecycle::require_owner() const {
    if (!_owner || spdk_get_thread() != _owner) {
        SPDK_ERRLOG("PG lifecycle accessed outside its owner thread\n");
        std::terminate();
    }
}

void pg_lifecycle::post(std::function<void()> work) {
    if (spdk_get_thread() == _owner) return work();
    auto task = std::make_unique<std::function<void()>>(std::move(work));
    if (!spdk_thread_send_msg(_owner, [](void* arg) {
        std::unique_ptr<std::function<void()>> done(static_cast<std::function<void()>*>(arg));
        (*done)();
    }, task.get())) {
        task.release();
        return;
    }
    std::lock_guard lock(_delivery_mutex);
    _deliveries.push_back(std::move(*task));
}

int pg_lifecycle::poll_completions() {
    std::deque<std::function<void()>> pending;
    {
        std::lock_guard lock(_delivery_mutex);
        pending.swap(_deliveries);
    }
    for (auto& done : pending) done();
    return pending.empty() ? SPDK_POLLER_IDLE : SPDK_POLLER_BUSY;
}

std::optional<pg_lifecycle::routed_shard> pg_lifecycle::find(pg_key key) const {
    const auto entry = _routes.find(key);
    if (entry == _routes.end() || entry->second.creating || entry->second.deleting || entry->second.quarantined)
        return std::nullopt;
    return entry->second.target;
}

int pg_lifecycle::check_active() const {
    require_owner();
    switch (_state) {
    case osd_state::OSD_STARTING: return err::OSD_STARTING;
    case osd_state::OSD_ACTIVE: return 0;
    case osd_state::OSD_DOWN: return err::OSD_DOWN;
    }
    return err::PG_OPERATION_FAILED;
}

void pg_lifecycle::finish_lifecycle() {
    if (--_lifecycle_operations == 0 && _state == osd_state::OSD_DOWN) stop_shards();
}

void pg_lifecycle::start(utils::context* complete, std::shared_ptr<const pg_event_handlers> events) {
    require_owner();
    if (_state == osd_state::OSD_DOWN) return complete->complete(-ESHUTDOWN);
    _completion_poller.register_poller([](void* arg) {
        return static_cast<pg_lifecycle*>(arg)->poll_completions();
    }, this, 1000, "pg_lifecycle_completions");
    ++_lifecycle_operations;
    for (auto& manager : _managers) manager->_events = events;
    _mutable->start([self = shared_from_this(), complete](void*, int rc) {
        self->post([self, complete, rc]() mutable {
            if (!rc) {
                if (self->_state == osd_state::OSD_STARTING) self->_state = osd_state::OSD_ACTIVE;
                else rc = -ESHUTDOWN;
            }
            complete->complete(rc);
            self->finish_lifecycle();
        });
    }, nullptr);
}

void pg_lifecycle::stop(utils::complete_fun fun, void* arg) {
    require_owner();
    if (_stop_result) return fun(arg, *_stop_result);
    _stop_waiters.emplace_back([fun = std::move(fun), arg](int rc) { fun(arg, rc); });
    if (_state == osd_state::OSD_DOWN) return;
    _state = osd_state::OSD_DOWN;
    if (!_lifecycle_operations) stop_shards();
}

void pg_lifecycle::complete_stop(int rc) {
    _completion_poller.unregister_poller();
    _stop_result = rc;
    auto waiters = std::move(_stop_waiters);
    for (auto& done : waiters) done(rc);
}

void pg_lifecycle::stop_shards() {
    const auto count = _managers.size();
    if (!count) return complete_stop(0);
    auto self = shared_from_this();
    auto* complete = new utils::multi_complete(count, 1,
      [self](void*, int rc) { self->complete_stop(rc); }, nullptr);
    const auto finish = [self, complete](void*, int rc) {
        self->post([complete, rc] { complete->complete(rc); });
    };
    for (uint32_t shard = 0; shard < count; ++shard) {
        const auto rc = _shard.invoke_on(shard, [this, shard, finish] {
            local(shard)._repair_poller.unregister_poller();
            local(shard).stop_migrations([this, shard, finish] {
                _mutable->stop(shard, [this, shard, finish](void*, int rc) {
                    if (rc) return finish(nullptr, rc);
                    local(shard).stop_instances(finish, nullptr);
                }, nullptr);
            });
        });
        if (rc) finish(nullptr, rc);
    }
}

void pg_lifecycle::finish_creation(pg_key key, bool existing, int rc) {
    if (rc && !existing) _routes.erase(key);
    else _routes.at(key).creating = false;
}

int pg_lifecycle::create_partition(uint64_t pool, uint64_t pg, uint32_t shard,
                                   std::vector<pg::osd_info_t>&& osds, pm_complete&& done,
                                   void* arg, pg::storage_policy policy) {
    if (const auto rc = check_active(); rc) return done(arg, rc), rc;
    if (shard >= _managers.size()) return done(arg, -EINVAL), -EINVAL;
    const pg_key key{pool, pg};
    auto [entry, inserted] = _routes.try_emplace(key, route{{shard, _next_generation}});
    auto& route = entry->second;
    if (route.target.shard != shard) return done(arg, -EINVAL), -EINVAL;
    if (route.creating || route.deleting || route.quarantined) return done(arg, -EBUSY), -EBUSY;
    if (inserted) ++_next_generation;
    route.creating = true;
    ++_lifecycle_operations;
    const auto target = route.target;
    const auto finish = [self = shared_from_this(), key, existing = !inserted, done = std::move(done), arg](void*, int rc) {
        self->post([self, key, existing, done, arg, rc] {
            self->finish_creation(key, existing, rc);
            done(arg, rc);
            self->finish_lifecycle();
        });
    };
    const auto rc = _shard.invoke_on(shard,
      [this, pool, pg, target, osds = std::move(osds), finish, policy]() mutable {
        local(target).create_pg(pool, pg, std::move(osds), target.generation, finish, nullptr, policy);
      });
    if (rc) finish(nullptr, rc);
    return rc;
}

void pg_lifecycle::load_partition(uint32_t shard, pg_key key, recovered_pg_partition partition,
                                  pm_complete done, void* arg) {
    const auto generation = _next_generation;
    if (!_routes.try_emplace(key, route{{shard, generation}, true}).second) return done(arg, -EEXIST);
    ++_next_generation;
    const auto finish = [self = shared_from_this(), key, done = std::move(done), arg](void*, int rc) {
        self->post([self, key, done, arg, rc] {
            self->finish_creation(key, false, rc);
            done(arg, rc);
        });
    };
    const auto rc = _shard.invoke_on(shard,
      [this, key, shard, generation, finish, partition = std::move(partition)]() mutable {
        local(shard).load_pg(key.first, key.second, generation, std::move(partition), finish, nullptr);
      });
    if (rc) finish(nullptr, rc);
}

int pg_lifecycle::delete_partition(uint64_t pool, uint64_t pg, pm_complete&& done, void* arg) {
    if (const auto rc = check_active(); rc) return done(arg, rc), rc;
    const pg_key key{pool, pg};
    const auto entry = _routes.find(key);
    if (entry == _routes.end()) return done(arg, 0), 0;
    auto& route = entry->second;
    if (route.creating || route.deleting) return done(arg, -EBUSY), -EBUSY;
    route.deleting = true;
    ++_lifecycle_operations;
    const auto target = route.target;
    auto irreversible = std::make_shared<bool>(false);
    const auto finish = [self = shared_from_this(), key, irreversible, done = std::move(done), arg](void*, int rc) {
        self->post([self, key, destructive = *irreversible, done, arg, rc] {
            if (!rc) self->_routes.erase(key);
            else {
                auto& route = self->_routes.at(key);
                route.deleting = false;
                route.quarantined |= destructive;
            }
            done(arg, rc);
            self->finish_lifecycle();
        });
    };
    const auto rc = _shard.invoke_on(target, [this, pool, pg, target, irreversible, finish] {
        local(target).delete_pg(pool, pg, target.generation, finish, nullptr, *irreversible);
    });
    if (rc) finish(nullptr, rc);
    return rc;
}

pm_complete pg_lifecycle::track(pm_complete done, void* arg) {
    ++_lifecycle_operations;
    return [self = shared_from_this(), done = std::move(done), arg](void*, int rc) {
        self->post([self, done, arg, rc] {
            done(arg, rc);
            self->finish_lifecycle();
        });
    };
}

int pg_lifecycle::active_partition(uint64_t pool, uint64_t pg, pm_complete&& done, void* arg) {
    if (const auto rc = check_active(); rc) return done(arg, rc), rc;
    const auto target = find({pool, pg});
    if (!target) return done(arg, err::PG_NOT_FOUND), err::PG_NOT_FOUND;
    const auto finish = track(std::move(done), arg);
    const auto rc = _shard.invoke_on(*target, [this, pool, pg, target = *target, finish] {
        local(target).active_pg(pool, pg, target, finish, nullptr);
    });
    if (rc) finish(nullptr, rc);
    return rc;
}

int pg_lifecycle::refresh_pg_peer_endpoints(uint64_t pool, uint64_t pg, uint32_t shard,
                                            std::vector<pg::osd_info_t> osds, pm_complete&& done, void* arg,
                                            pg::storage_policy policy, uint64_t epoch) {
    if (const auto rc = check_active(); rc) return done(arg, rc), rc;
    if (shard >= _managers.size()) return done(arg, -EINVAL), -EINVAL;
    const auto target = find({pool, pg});
    if (!target || target->shard != shard) return done(arg, err::PG_NOT_FOUND), err::PG_NOT_FOUND;
    const auto finish = track(std::move(done), arg);
    const auto rc = _shard.invoke_on(shard, [this, pool, pg, target = *target, osds = std::move(osds), finish, policy, epoch] {
        finish(nullptr, local(target).refresh_peer_endpoints(target, pool, pg, osds, policy, epoch));
    });
    if (rc) finish(nullptr, rc);
    return rc;
}

void pg_lifecycle::fence_immutable(uint64_t pool, uint64_t pg, uint32_t shard, uint64_t epoch, bool retire,
                                 std::vector<int32_t> members, std::optional<pg::migration_grant> grant,
                                 pm_complete done) {
    if (const auto rc = check_active(); rc) return done(nullptr, rc);
    const auto target = find({pool, pg});
    if (!target || target->shard != shard) return done(nullptr, err::PG_NOT_FOUND);
    const auto finish = track(std::move(done), nullptr);
    const auto rc = _shard.invoke_on(shard, [this, pool, pg, target = *target, epoch, retire, members = std::move(members),
                                           grant = std::move(grant), finish]() mutable {
        local(target).fence_immutable(target, pool, pg, epoch, retire, members, std::move(grant), finish);
    });
    if (rc) finish(nullptr, rc);
}

void pg_lifecycle::stage_migration(uint64_t pool, uint64_t pg, uint32_t shard, std::vector<int32_t> sources,
                                   pg::migration_grant grant, pg::storage_policy policy, bool activate, pm_complete done) {
    if (const auto rc = check_active(); rc) return done(nullptr, rc);
    if (shard >= _managers.size()) return done(nullptr, -EINVAL);
    const auto active = find({pool, pg});
    if (active && active->shard != shard) return done(nullptr, -ESTALE);
    const auto finish = track(std::move(done), nullptr);
    const auto rc = _shard.invoke_on(shard, [this, pool, pg, shard, sources = std::move(sources), grant = std::move(grant),
                                           policy, activate, finish]() mutable {
        local(shard).stage_migration(pool, pg, std::move(sources), std::move(grant), policy, activate, finish);
    });
    if (rc) finish(nullptr, rc);
}

void pg_lifecycle::select_migrated(uint64_t pool, uint64_t pg, uint32_t shard, uint64_t epoch,
                                  std::vector<int32_t> members, pg::storage_policy policy, pm_complete done) {
    if (const auto rc = check_active(); rc) return done(nullptr, rc);
    if (shard >= _managers.size()) return done(nullptr, -EINVAL);
    const pg_key key{pool, pg};
    const auto pos = _routes.find(key);
    const auto previous = find(key);
    if (pos != _routes.end() && (!previous || previous->shard != shard)) return done(nullptr, -ESTALE);
    if (!previous && members.empty()) return done(nullptr, 0);

    const auto generation = _next_generation++;
    const bool remove = members.empty();
    _routes.try_emplace(key, route{{shard, generation}}).first->second.creating = true;
    const auto finish = track([this, key, previous, remove, shard, generation, done = std::move(done)](void*, int rc) {
        if ((!rc && remove) || (rc && !previous)) _routes.erase(key);
        else {
            auto& entry = _routes.at(key);
            if (!rc) entry.target = {shard, generation};
            entry.creating = false;
        }
        done(nullptr, rc);
    }, nullptr);
    const auto rc = _shard.invoke_on(shard, [this, key, shard, epoch, members = std::move(members),
                                           policy, previous, generation, finish] {
        finish(nullptr, local(shard).select_migrated(key.first, key.second, epoch, members, policy,
            previous ? std::optional(previous->generation) : std::nullopt, generation));
    });
    if (rc) finish(nullptr, rc);
}

int pg_lifecycle::change_pg_membership(uint64_t pool, uint64_t pg, std::vector<pg::osd_info_t> osds,
                                       utils::context* complete) {
    auto rc = check_active();
    if (!rc) {
        const auto target = find({pool, pg});
        if (!target) rc = err::PG_NOT_FOUND;
        else rc = _shard.invoke_on(*target, [this, pool, pg, target = *target, osds = std::move(osds), complete] {
            local(target).change_membership(target, pool, pg, osds, complete);
        });
    }
    if (rc && complete) complete->complete(rc);
    return rc;
}

struct pg_lifecycle::recovery_shard {
    pg_lifecycle* lifecycle;
    uint32_t shard;
    pg_recovery::partition_index partitions;
    localstore::object_blob_index objects;
    utils::context* done;

    static void next(void* arg, int rc) {
        std::unique_ptr<recovery_shard> state(static_cast<recovery_shard*>(arg));
        if (rc) return state->done->complete(rc);
        auto& lifecycle = *state->lifecycle;
        const auto shard = state->shard;
        if (state->partitions.empty()) {
            if (!state->objects.empty()) {
                for (const auto& [name, _] : state->objects)
                    SPDK_ERRLOG("Orphaned object blobs for PG %s on shard %u; refusing recovery\n", name.c_str(), shard);
                return state->done->complete(-EUCLEAN);
            }
            auto* done = state->done;
            const auto dispatched = lifecycle._shard.invoke_on(shard, [owner = lifecycle.shared_from_this(), shard, done] {
                pg_manager::recovery_map recovered;
                owner->local(shard).collect_recovered(recovered);
                owner->post([owner, shard, done, recovered = std::move(recovered)]() mutable {
                    owner->_recovered_pgs[shard] = std::move(recovered);
                    done->complete(0);
                });
            });
            if (dispatched) done->complete(dispatched);
            return;
        }

        auto entry = state->partitions.extract(state->partitions.begin());
        const auto& name = entry.key();
        const auto dot = name.find('.');
        if (dot == std::string::npos) return state->done->complete(-EINVAL);
        pg_key key;
        try {
            key = {std::stoull(name.substr(0, dot)), std::stoull(name.substr(dot + 1))};
        } catch (const std::logic_error&) {
            return state->done->complete(-EINVAL);
        }
        auto* blob = entry.mapped();
        const void* type = nullptr;
        size_t length = 0;
        blob_type kind{};
        if (!spdk_blob_get_xattr_value(blob, "type", &type, &length) && length == sizeof(kind))
            std::memcpy(&kind, type, length);
        const auto immutable_name = name + pg::native_object_namespace_suffix;
        const auto is_immutable = kind == blob_type::immutable_pg;
        const auto epoch_marker = name.find(immutable::staging_epoch_prefix, dot + 1);
        if (epoch_marker != std::string::npos) {
            if (!is_immutable) return state->done->complete(-EILSEQ);
            const auto* first = name.data() + epoch_marker + immutable::staging_epoch_prefix.size();
            const auto* last = name.data() + name.size();
            uint64_t epoch{};
            const auto parsed = std::from_chars(first, last, epoch);
            if (parsed.ec != std::errc{} || parsed.ptr != last || !epoch ||
                name != immutable::partition_name(key.first, key.second, epoch) || state->objects.contains(name))
                return state->done->complete(-EILSEQ);
            auto objects = state->objects.extract(immutable_name);
            auto* pending = state.release();
            auto owner = lifecycle.shared_from_this();
            const auto dispatched = lifecycle._shard.invoke_on(shard,
              [owner, shard, key, epoch, pending, partition = recovered_pg_partition{
                  blob, objects.empty() ? object_store::container{} : std::move(objects.mapped())}]() mutable {
                const auto result = owner->local(shard).load_staging(key.first, key.second, epoch, std::move(partition));
                owner->post([pending, result] { next(pending, result); });
            });
            if (dispatched) next(pending, dispatched);
            return;
        }
        if (is_immutable && state->objects.contains(name)) {
            SPDK_ERRLOG("Unsupported legacy Immutable objects for PG %s on shard %u; refusing recovery\n",
                        name.c_str(), shard);
            return state->done->complete(-ENOTSUP);
        }
        if (!is_immutable && state->objects.contains(immutable_name)) return state->done->complete(-EUCLEAN);
        auto objects = state->objects.extract(is_immutable ? immutable_name : name);
        lifecycle.load_partition(shard, key,
          {blob, objects.empty() ? object_store::container{} : std::move(objects.mapped())},
          next, state.release());
    }
};

void pg_lifecycle::recover(pg_recovery& recovery, utils::complete_fun done) {
    if (const auto rc = check_active(); rc) return done(nullptr, rc);
    const auto count = _shard.count();
    if (!count) return done(nullptr, 0);
    ++_lifecycle_operations;
    auto* complete = new utils::multi_complete(count, 1,
      [self = shared_from_this(), done = std::move(done)](void*, int rc) {
          done(nullptr, rc);
          self->finish_lifecycle();
      }, nullptr);
    for (uint32_t shard = 0; shard < count; ++shard) {
        recovery_shard::next(new recovery_shard{
          this, shard, std::move(recovery._partitions[shard]), std::move(recovery._objects[shard]), complete}, 0);
    }
}
