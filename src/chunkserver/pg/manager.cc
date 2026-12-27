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
#include "pg/mutable/pg.h"
#include "pg/mutable/raftgroup/raft.h"
#include "pg/immutable/pg.h"
#include "pg/immutable/transfer.h"
#include "transport/rpc/connect_cache.h"
#include "runtime/observability/io_metrics.h"

#include <chrono>
#include <cstdlib>
#include <string_view>
#include <type_traits>
#include <openssl/rand.h>
#include "spdk/env.h"
#include "spdk/log.h"
#include "localstore/core/blob_manager.h"
#include "localstore/objectstore/blob_recovery.h"
#include "pg/blob_recovery.h"
#include "pg/blob_types.h"
#include "pg/mutable_runtime.h"
#include "error.h"

namespace {
std::optional<osd::ec_layout> erasure_layout(pg::storage_policy policy) {
    osd::ec_layout layout;
    layout.set_version(1);
    switch (policy) {
    case pg::storage_policy::ec_2_1: layout.set_data(2); layout.set_parity(1); break;
    case pg::storage_policy::ec_4_2: layout.set_data(4); layout.set_parity(2); break;
    case pg::storage_policy::ec_8_2: layout.set_data(8); layout.set_parity(2); break;
    default: return std::nullopt;
    }
    return layout;
}

bool matches_policy(const immutable::pg& replica, const std::vector<pg::osd_info_t>& peers,
                    pg::storage_policy policy, uint64_t epoch = pg::fixed_placement_epoch) {
    return replica.storage_policy() == policy && replica.matches(peers) &&
           replica.status(epoch) == 0;
}
}

pg_manager::pg_manager(uint32_t shard, spdk_thread* owner, int node, mutable_runtime& runtime,
                       std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool,
                       std::shared_ptr<connect_cache> connections, uint32_t repair_interval_ms)
  : _shard_id(shard), _owner(owner), _node_id(node), _mutable(runtime), _payload_pool(std::move(payload_pool)),
    _connections(std::move(connections)), _repair_interval_ms(repair_interval_ms), _repair_poller(owner) {}
pg_manager::~pg_manager() = default;

pg_manager::instance* pg_manager::find_pg(routed_shard shard, uint64_t pool, uint64_t id) {
    if (!on_owner() || shard.shard != _shard_id) return nullptr;
    auto& registry = _registry;
    const auto it = registry.find(pg_key{pool, id});
    return it == registry.end() || it->second.deleting || it->second.generation != shard.generation
      ? nullptr : &it->second.pg;
}

bool pg_manager::on_owner() const {
    return _owner && spdk_get_thread() == _owner;
}

std::shared_ptr<raft_server_t> pg_manager::find_local_peer_raft(uint64_t pool, uint64_t id) {
    if (!on_owner()) return nullptr;
    const auto entry = _registry.find(pg_key{pool, id});
    if (entry == _registry.end() || entry->second.deleting) return nullptr;
    const auto* pg = std::get_if<std::shared_ptr<mutable_pg>>(&entry->second.pg);
    return pg ? (*pg)->_raft : nullptr;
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

void pg_manager::fence_immutable(routed_shard target, uint64_t pool, uint64_t pg, uint64_t epoch, bool retire,
                                const std::vector<int32_t>& members, std::optional<pg::migration_grant> grant,
                                pm_complete done) {
    auto replica = get_immutable_pg(target, pool, pg);
    if (!replica) return done(nullptr, err::PG_NOT_FOUND);
    const auto& stored = replica->members();
    if (!std::equal(stored.begin(), stored.end(), members.begin(), members.end())) return done(nullptr, -ESTALE);
    if (retire) {
        if (!grant) return done(nullptr, -EINVAL);
        return replica->retire_source(epoch, grant->target_epoch, grant->targets, grant->permit,
          [replica, done = std::move(done)](int rc) { done(nullptr, rc); });
    }
    replica->seal(epoch, [replica, epoch, grant = std::move(grant), done = std::move(done)](int rc) {
        if (!rc && grant) rc = replica->authorize_export(epoch, grant->target_epoch, grant->targets, grant->permit);
        done(nullptr, rc);
    });
}

void pg_manager::collect_recovered(recovery_map& pools) {
    for (const auto& [key, entry] : _registry) {
        if (auto* pg = std::get_if<std::shared_ptr<mutable_pg>>(&entry.pg)) {
            pools[key.first].push_back((*pg)->recovery_info());
        } else if (auto* pg = std::get_if<std::shared_ptr<immutable::pg>>(&entry.pg)) {
            const auto& members = (*pg)->members();
            pools[key.first].push_back({.pg_id = key.second, .active = false,
                .osds = {members.begin(), members.end()}, .shard = _shard_id, .immutable = true,
                .policy = (*pg)->storage_policy(), .placement_epoch = (*pg)->placement_epoch()});
        }
    }
}

void pg_manager::stage_migration(uint64_t pool, uint64_t pg, std::vector<int32_t> sources,
                                 ::pg::migration_grant grant, ::pg::storage_policy policy, bool activate, pm_complete done) {
    if (!on_owner() || grant.permit.size() != 32 || grant.target_epoch <= ::pg::fixed_placement_epoch ||
        std::find(grant.targets.begin(), grant.targets.end(), _node_id) == grant.targets.end()) return done(nullptr, -EINVAL);
    const staging_key key{{pool, pg}, grant.target_epoch};
    if (activate) {
        const auto found = _staging.find(key);
        if (found == _staging.end() || !found->second.replica) return done(nullptr, -ENOENT);
        auto replica = found->second.replica;
        auto source = replica->migration_source(key.second, sources, grant.targets, policy);
        if (!source) return done(nullptr, -ESTALE);
        return replica->activate_staged(*source, grant.permit, [this, key, replica, done = std::move(done)](int rc) {
            if (!rc) mark_target_completed(key, _staging.at(key), true);
            done(nullptr, rc);
        });
    }
    auto [it, inserted] = _staging.try_emplace(key);
    if (!inserted && !it->second.replica) return done(nullptr, -EBUSY);
    std::vector<::pg::osd_info_t> members;
    if (inserted) {
        members.reserve(grant.targets.size());
        for (const auto target : grant.targets) members.push_back({.node_id = target});
    }
    auto ready = [this, key, sources = std::move(sources), grant = std::move(grant), policy,
                  done = std::move(done)](int rc, std::shared_ptr<immutable::pg> replica) mutable {
        auto& entry = _staging.at(key);
        if (!replica) {
            _staging.erase(key);
            return done(nullptr, rc ? rc : -EBUSY);
        }
        entry.replica = std::move(replica);
        if (rc) return done(nullptr, rc);
        auto source = entry.replica->migration_source(key.second, sources, grant.targets, policy);
        if (!source || (entry.source && (entry.permit != grant.permit ||
            entry.source->SerializeAsString() != source->SerializeAsString()))) return done(nullptr, -ESTALE);
        const int proof = entry.replica->migration_completion(*source, grant.permit);
        if (proof && proof != -ENOENT) return done(nullptr, proof);
        if (!entry.source) {
            entry.source = std::move(source);
            entry.permit = std::move(grant.permit);
        }
        if (!proof) mark_target_completed(key, entry);
        if (!entry.complete && !_migration_polling) {
            _migration_poller.register_poller([](void* opaque) {
                return static_cast<pg_manager*>(opaque)->poll_migration();
            }, this, 1000, "immutable_migration");
            _migration_polling = true;
        }
        done(nullptr, 0);
    };
    if (!inserted) {
        auto replica = it->second.replica;
        return replica->confirm_staging_config([replica, ready = std::move(ready)](int rc) mutable {
            ready(rc, replica);
        });
    }
    immutable::create(_node_id, _shard_id, pool, pg, members, _payload_pool, std::move(ready),
                      policy == ::pg::storage_policy::immutable_quorum, erasure_layout(policy), key.second);
}

void pg_manager::mark_target_completed(const staging_key& key, staged_entry& entry, bool activated) {
    const bool completed = std::exchange(entry.complete, true);
    const bool changed = activated && !std::exchange(entry.activated, true);
    if ((completed && !changed) || !_events || !_events->target_completed) return;
    const auto& members = entry.replica->members();
    _events->target_completed({key.first.first, key.first.second, _shard_id, key.second,
                               {members.begin(), members.end()}, entry.activated});
}

int pg_manager::select_migrated(uint64_t pool, uint64_t pg, uint64_t epoch, std::span<const int32_t> members,
                                ::pg::storage_policy policy, std::optional<uint64_t> previous_generation,
                                uint64_t generation) {
    if (!on_owner() || epoch <= ::pg::fixed_placement_epoch) return -EINVAL;
    const pg_key key{pool, pg};
    const auto current = _registry.find(key);
    if ((current != _registry.end()) != previous_generation.has_value()) return -ESTALE;
    std::shared_ptr<immutable::pg> predecessor;
    if (current != _registry.end()) {
        auto& entry = current->second;
        if (entry.deleting || entry.generation != *previous_generation) return -ESTALE;
        const auto* local = std::get_if<std::shared_ptr<immutable::pg>>(&entry.pg);
        if (!local || !*local) return -ESTALE;
        if ((*local)->matches_activated(epoch, members, policy)) {
            entry.generation = generation;
            return 0;
        }
        if (!(*local)->retired() || (*local)->placement_epoch() >= epoch) return -ESTALE;
        predecessor = *local;
    }

    const auto staged = _staging.find({key, epoch});
    if (!members.empty() && (staged == _staging.end() || !staged->second.replica ||
        !staged->second.replica->matches_activated(epoch, members, policy))) return -ESTALE;
    if (predecessor) {
        auto [parked, inserted] = _staging.try_emplace({key, predecessor->placement_epoch()});
        if (!inserted) return -EEXIST;
        parked->second.replica = std::move(predecessor);
        _registry.erase(current);
    }
    if (members.empty()) return 0;

    auto replica = std::move(staged->second.replica);
    _staging.erase(staged);
    observe_freeze(*replica, pool, pg);
    enable_repair(*replica);
    _registry.emplace(key, registry_entry{std::move(replica), false, generation, true});
    return 0;
}

std::shared_ptr<immutable::migration::transfer> pg_manager::make_transfer(const staging_key& key, const staged_entry& entry) {
    using namespace immutable::migration;
    std::string replay(16, '\0');
    if (RAND_bytes(reinterpret_cast<unsigned char*>(replay.data()), replay.size()) != 1) return {};
    std::vector<transfer::source> sources;
    for (const auto peer : entry.source->members()) {
        osd::migration_read_request route;
        route.set_pool_id(key.first.first);
        route.set_pg_id(key.first.second);
        route.set_shard_id(_shard_id);
        route.set_source_epoch(entry.source->epoch());
        route.set_target_epoch(key.second);
        route.set_source_osd(peer);
        route.set_target_osd(_node_id);
        route.set_permit(entry.permit);
        route.set_replay(replay);
        if (peer == _node_id) {
            sources.push_back(peer_source([this](osd::migration_read_request input, auto done) {
                auto reply = std::make_shared<osd::migration_read_reply>();
                read_migration(input, *reply, [reply, done = std::move(done)](int rc) { done(rc, *reply); });
            }, std::move(route)));
        } else {
            if (!_connections) return {};
            auto channel = _connections->get_connect(_shard_id, peer);
            if (!channel) return {};
            sources.push_back(remote_source(std::move(channel), std::move(route)));
        }
    }
    return std::make_shared<transfer>(*entry.source, std::move(sources), entry.replica, entry.permit);
}

int pg_manager::poll_migration() {
    if (_migration_busy) return SPDK_POLLER_IDLE;
    if (!_migration) {
        auto it = _migration_cursor ? _staging.upper_bound(*_migration_cursor) : _staging.begin();
        const auto now = std::chrono::steady_clock::now();
        for (unsigned inspected = 0; inspected < 16 && it != _staging.end(); ++inspected, ++it) {
            auto& [key, entry] = *it;
            _migration_cursor = key;
            if (!entry.source || entry.complete || entry.retry > now) continue;
            _migration = make_transfer(key, entry);
            if (_migration) break;
            entry.retry = now + std::chrono::seconds(1);
        }
        if (!_migration) {
            if (it == _staging.end()) _migration_cursor.reset();
            return SPDK_POLLER_IDLE;
        }
    }
    _migration_busy = true;
    auto job = _migration;
    job->step([this](int rc, bool complete) {
        _migration_busy = false;
        if (_drain_migration) {
            _migration.reset();
            return std::exchange(_drain_migration, {})();
        }
        if (!rc && !complete) return;
        auto& entry = _staging.at(*_migration_cursor);
        if (!rc && complete) mark_target_completed(*_migration_cursor, entry);
        entry.retry = std::chrono::steady_clock::now() + std::chrono::seconds(1);
        _migration.reset();
    });
    return SPDK_POLLER_BUSY;
}

void pg_manager::stop_migrations(std::function<void()> done) {
    _migration_poller.unregister_poller();
    _migration_polling = false;
    if (_migration_busy) {
        _drain_migration = std::move(done);
        return;
    }
    _migration.reset();
    done();
}

void pg_manager::observe_freeze(immutable::pg& pg, uint64_t pool, uint64_t id) {
    if (_events && _events->immutable_frozen) {
        pg.on_freeze([events = _events, pool, id, shard = _shard_id] {
            events->immutable_frozen(pool, id, shard);
        });
    }
}

void pg_manager::enable_repair(const immutable::pg& replica) {
    if (!replica.repairs() || !_connections || _repair_busy) return;
    _repair_busy = std::make_shared<bool>(false);
    _repair_poller.register_poller([](void* arg) {
        return static_cast<pg_manager*>(arg)->poll_repair();
    }, this, uint64_t(_repair_interval_ms) * 1000, "immutable_repair");
}

int pg_manager::poll_repair() {
    if (*_repair_busy) return SPDK_POLLER_IDLE;
    auto item = _repair_cursor ? _registry.upper_bound(*_repair_cursor) : _registry.begin();
    for (unsigned inspected = 0; inspected < 16 && item != _registry.end(); ++inspected, ++item) {
        const auto& [key, entry] = *item;
        _repair_cursor = key;
        if (!entry.ready || entry.deleting) continue;
        const auto* replica = std::get_if<std::shared_ptr<immutable::pg>>(&entry.pg);
        if (!replica || !(*replica)->repairs()) continue;
        *_repair_busy = true;
        if ((*replica)->repair_step(*_connections, key.first, key.second,
                                     [busy = _repair_busy](int) { *busy = false; })) return SPDK_POLLER_BUSY;
        *_repair_busy = false;
    }
    if (item == _registry.end()) _repair_cursor.reset();
    return SPDK_POLLER_IDLE;
}

void pg_manager::create_pg(
        uint64_t pool_id, uint64_t pg_id, std::vector<pg::osd_info_t> osds,
        uint64_t incarnation, pm_complete cb_fn, void* arg, pg::storage_policy policy) {
    const bool immutable = policy != pg::storage_policy::mutable_raft;
    const bool quorum = policy == pg::storage_policy::immutable_quorum;
    const auto name = pg_key{pool_id, pg_id};
    auto& registry = _registry;
    if (const auto it = registry.find(name); it != registry.end()) {
        if (it->second.deleting || std::holds_alternative<std::monostate>(it->second.pg)) return cb_fn(arg, -EBUSY);
        auto* existing = std::get_if<std::shared_ptr<immutable::pg>>(&it->second.pg);
        if (immutable != bool(existing)) return cb_fn(arg, -EINVAL);
        if (existing && !matches_policy(**existing, osds, policy)) {
            (*existing)->freeze();
            return cb_fn(arg, -ENOTSUP);
        }
        return cb_fn(arg, 0);
    }

    registry.emplace(name, registry_entry{.generation = incarnation});
    auto complete = [this, name, cb_fn = std::move(cb_fn), arg](int rc, auto created) {
        auto& registry = _registry;
        if (created) {
            if constexpr (std::is_same_v<decltype(created), std::shared_ptr<immutable::pg>>) {
                observe_freeze(*created, name.first, name.second);
                if (!rc) enable_repair(*created);
            }
            auto& entry = registry.at(name);
            entry.pg = std::move(created);
            entry.ready = rc == 0;
        } else {
            registry.erase(name);
        }
        cb_fn(arg, rc);
    };
    if (immutable) {
        immutable::create(_node_id, _shard_id, pool_id, pg_id, osds, _payload_pool,
                          std::move(complete), quorum, erasure_layout(policy));
    } else {
        _mutable.create(_shard_id, pool_id, pg_id, std::move(osds), _events, std::move(complete));
    }
}

void pg_manager::stop_instances(utils::complete_fun fun, void* arg) {
    auto& registry = _registry;
    if (registry.empty() && _staging.empty()) return fun(arg, 0);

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
    batch->pgs.reserve(registry.size() + _staging.size());
    for (auto& [_, entry] : registry) batch->pgs.push_back(std::move(entry.pg));
    registry.clear();
    for (auto& [_, staged] : _staging) batch->pgs.push_back(std::move(staged.replica));
    _staging.clear();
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

int pg_manager::load_staging(uint64_t pool, uint64_t pg, uint64_t epoch, recovered_pg_partition partition) {
    const auto key = std::pair{pg_key{pool, pg}, epoch};
    if (_staging.contains(key)) return -EEXIST;
    auto& [blob, objects] = partition;
    std::shared_ptr<immutable::pg> instance;
    const auto rc = immutable::restore(_node_id, _shard_id, pool, pg, blob, std::move(objects),
                                       _payload_pool, &instance, epoch);
    if (!rc) _staging[key].replica = std::move(instance);
    return rc;
}

void pg_manager::load_pg(uint64_t pool_id, uint64_t pg_id, uint64_t incarnation, recovered_pg_partition partition, pm_complete cb_fn, void *arg){
    auto& [blob, objects] = partition;
    const void* type = nullptr;
    size_t length = 0;
    blob_type blob_kind{};
    if (!spdk_blob_get_xattr_value(blob, "type", &type, &length) && length == sizeof(blob_kind))
        std::memcpy(&blob_kind, type, length);
    if (blob_kind == blob_type::immutable_pg) {
        std::shared_ptr<immutable::pg> instance;
        int rc = immutable::restore(_node_id, _shard_id, pool_id, pg_id, blob, std::move(objects),
                                    _payload_pool, &instance);
        if (rc) return cb_fn(arg, rc);
        observe_freeze(*instance, pool_id, pg_id);
        const bool ready = !instance->repairs();
        _registry.emplace(pg_key{pool_id, pg_id},
          registry_entry{std::move(instance), false, incarnation, ready});
        return cb_fn(arg, 0);
    }
    _mutable.restore(_shard_id, pool_id, pg_id, {blob, std::move(objects)}, _events,
      [this, incarnation, pool_id, pg_id, cb_fn = std::move(cb_fn), arg](int rc, std::shared_ptr<mutable_pg> instance) {
        if (!rc) _registry.emplace(pg_key{pool_id, pg_id}, registry_entry{std::move(instance), false, incarnation, true});
        cb_fn(arg, rc);
      });
}

void pg_manager::delete_pg(uint64_t pool_id, uint64_t pg_id, uint64_t incarnation, pm_complete cb_fn, void *arg, bool& irreversible){
    if (auto instance = get_immutable_pg({_shard_id, incarnation}, pool_id, pg_id)) {
        instance->freeze();
        cb_fn(arg, -ENOTSUP); // Destructive pool removal needs a retired-configuration barrier.
        return;
    }
    const auto name = pg_key{pool_id, pg_id};
    auto& registry = _registry;
    auto entry = registry.find(name);
    if (entry == registry.end()) return cb_fn(arg, 0);
    if (entry->second.generation != incarnation ||
        std::holds_alternative<std::monostate>(entry->second.pg)) return cb_fn(arg, -EBUSY);
    auto instance = std::get<std::shared_ptr<mutable_pg>>(entry->second.pg);
    // Raft shutdown is irreversible even if deletion of its log fails.
    irreversible = true;
    entry->second.deleting = true;
    _mutable.erase(_shard_id, pool_id, pg_id, std::move(instance),
      [this, name, cb_fn = std::move(cb_fn)](void* arg, int rc) {
        auto& registry = _registry;
        if (!rc) registry.erase(name);
        cb_fn(arg, rc);
      }, arg);
}

void pg_manager::active_pg(uint64_t pool_id, uint64_t pg_id, routed_shard shard_id, pm_complete cb_fn, void *arg){
    if (get_immutable_pg(shard_id, pool_id, pg_id)) return cb_fn(arg, 0);
    auto pg = get_mutable_pg(shard_id, pool_id, pg_id);
    if (!pg) return cb_fn(arg, err::PG_NOT_FOUND);
    pg->activate();
    cb_fn(arg, 0);
}

int pg_manager::refresh_peer_endpoints(routed_shard target, uint64_t pool, uint64_t id,
                                       const std::vector<pg::osd_info_t>& osds, pg::storage_policy policy, uint64_t epoch) {
    if (auto replica = get_immutable_pg(target, pool, id)) {
        if (matches_policy(*replica, osds, policy, epoch)) {
            _registry.at({pool, id}).ready = true;
            enable_repair(*replica);
            return 0;
        }
        replica->freeze();
        return -ENOTSUP;
    }
    if (policy != pg::storage_policy::mutable_raft) return -ENOTSUP;
    auto replica = get_mutable_pg(target, pool, id);
    if (!replica) return err::PG_NOT_FOUND;
    replica->refresh_endpoints(osds);
    return 0;
}

void pg_manager::change_membership(routed_shard target, uint64_t pool, uint64_t id,
                                   const std::vector<pg::osd_info_t>& osds, utils::context* complete) {
    if (get_immutable_pg(target, pool, id)) {
        if (complete) complete->complete(-ENOTSUP);
        return;
    }
    if (auto replica = get_mutable_pg(target, pool, id)) {
        replica->change_membership(osds, complete);
    } else if (complete) {
        complete->complete(err::PG_NOT_FOUND);
    }
}

blob_scan_handlers pg_recovery::scan_handlers(uint32_t shards) {
    _partitions = std::vector<partition_index>(shards);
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
    handlers.emplace(blob_type::immutable_decision_log, blob_scan_handler{false, [](uint32_t, spdk_blob*) {
        SPDK_ERRLOG("Unsupported Immutable PG disk format; refusing recovery\n");
        return -EILSEQ;
    }});
    return handlers;
}

template<typename Run, typename Fail, typename Observe>
void pg_manager::with_local_pg(uint64_t pool, uint64_t pg, int missing, Run run, Fail fail,
                               Observe observe) {
    constexpr bool observed = !std::is_same_v<Observe, std::nullptr_t>;
    std::chrono::steady_clock::time_point started{};
    if constexpr (observed) started = std::chrono::steady_clock::now();
    if (!on_owner()) return fail(missing);
    auto& registry = _registry;
    const auto entry = registry.find(pg_key{pool, pg});
    const bool found = entry != registry.end() && entry->second.ready && !entry->second.deleting;
    if constexpr (observed) observe("pg_lookup", started, found ? 0 : missing);
    if (!found) return fail(missing);
    run(entry->second.pg, routed_shard{_shard_id, entry->second.generation});
}

void pg_manager::lookup_leader(uint64_t pool, uint64_t pg, osd::lookup_leader_reply& reply) {
    with_local_pg(pool, pg, err::PG_NOT_FOUND, [&reply](instance& entry, routed_shard) {
        const auto* local = std::get_if<std::shared_ptr<mutable_pg>>(&entry);
        if (!local || !*local) {
            reply.set_state(-ENOTSUP);
            return;
        }
        (*local)->observe_leader(*reply.mutable_leader());
    }, [&reply](int rc) { reply.set_state(rc); });
}

template<typename request_type, typename reply_type>
void pg_manager::dispatch(const request_type* request, reply_type* response, google::protobuf::Closure* done,
                         google::protobuf::RpcController*){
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

    const auto fail = [response, done, observe_dispatch](int rc) {
        response->set_state(rc);
        if constexpr (!std::is_same_v<reply_type, osd::read_reply>) response->set_not_admitted(true);
        observe_dispatch(rc);
        done->Run();
    };
    auto run = [request, response, done, observe_dispatch, fail](instance& entry, routed_shard) {
        if (std::holds_alternative<std::shared_ptr<immutable::pg>>(entry)) return fail(-ENOTSUP);
        auto* mutable_ptr = std::get_if<std::shared_ptr<mutable_pg>>(&entry);
        if (!mutable_ptr || !*mutable_ptr) return fail(err::PG_NOT_FOUND);
        auto pg = *mutable_ptr;
        if (const auto rc = pg->request_status()) {
            if constexpr (!std::is_same_v<reply_type, osd::read_reply>) {
                if (rc == err::PG_NOT_LEADER) pg->observe_leader(*response->mutable_leader());
            }
            return fail(rc);
        }
        pg->process(request, response, done);
        observe_dispatch(0);
    };
    with_local_pg(request->pool_id(), request->pg_id(), err::PG_NOT_FOUND,
                  std::move(run), fail, observe_admission);
}

void pg_manager::process(const osd::write_request* request, osd::write_reply* response,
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

void pg_manager::stat(const uint64_t pool_id,
                               const uint64_t pg_id,
                               const std::string& object_name,
                               stat_complete done) {
    auto done_holder = std::make_shared<stat_complete>(std::move(done));
    with_local_pg(pool_id, pg_id, err::PG_NOT_FOUND,
      [object_name, done_holder](instance& entry, routed_shard) {
        auto& done = *done_holder;
        uint32_t size{};
        if (std::holds_alternative<std::shared_ptr<immutable::pg>>(entry)) return done(-ENOTSUP, 0);
        if (auto* pg = std::get_if<std::shared_ptr<mutable_pg>>(&entry)) {
            auto rc = (*pg)->request_status();
            if (!rc) rc = (*pg)->stat(object_name, &size);
            return done(rc, size);
        }
        done(err::PG_NOT_FOUND, 0);
      }, [done_holder](int rc) { (*done_holder)(rc, 0); });
}

void pg_manager::list(const uint64_t pool_id,
                               const uint64_t pg_id,
                               const std::string& prefix,
                               const std::string& marker,
                               const uint32_t limit,
                               list_complete done) {
    auto done_holder = std::make_shared<list_complete>(std::move(done));
    with_local_pg(pool_id, pg_id, err::PG_NOT_FOUND,
      [prefix, marker, limit, done_holder](instance& entry, routed_shard) {
        auto& done = *done_holder;
        bool more{};
        std::vector<object_store::object_info> objects;
        int rc = err::PG_NOT_FOUND;
        if (std::holds_alternative<std::shared_ptr<immutable::pg>>(entry)) return done(-ENOTSUP, {}, false);
        if (auto* pg = std::get_if<std::shared_ptr<mutable_pg>>(&entry)) {
            rc = (*pg)->request_status();
            if (!rc) rc = (*pg)->list(prefix, marker, limit, &objects, &more);
            if (rc) return done(rc, {}, false);
        }
        std::vector<list_entry> entries;
        entries.reserve(objects.size());
        for (auto& object : objects) {
            entries.push_back({std::move(object.object_name), object.size});
        }
        done(rc, std::move(entries), more);
      }, [done_holder](int rc) { (*done_holder)(rc, {}, false); });
}

void pg_manager::process(const osd::native_chunk_request* request, osd::native_chunk_reply* response,
                         google::protobuf::Closure* done, google::protobuf::RpcController* controller) {
    const auto fail = [response, done](int rc) { response->set_state(rc); done->Run(); };
    with_local_pg(request->pool_id(), request->pg_id(), -EAGAIN,
      [request, response, done, controller, fail](instance& entry, routed_shard) {
        if (std::holds_alternative<std::monostate>(entry)) return fail(-EAGAIN);
        auto* local = std::get_if<std::shared_ptr<immutable::pg>>(&entry);
        if (!local || !*local) return fail(-ENOTSUP);
        auto pg = *local;
        pg->native(request, response, done, controller);
      }, fail);
}

void pg_manager::process(const osd::migration_read_request* request, osd::migration_read_reply* response,
                         google::protobuf::Closure* done) {
    read_migration(*request, *response, [response, done](int rc) { response->set_state(rc); done->Run(); });
}

void pg_manager::read_migration(const osd::migration_read_request& request, osd::migration_read_reply& response,
                                std::function<void(int)> done) {
    if (!on_owner() || request.shard_id() != _shard_id || request.source_osd() != _node_id)
        return done(-ESTALE);
    const auto entry = _registry.find({request.pool_id(), request.pg_id()});
    if (entry == _registry.end() || entry->second.deleting) return done(-ESTALE);
    const auto* local = std::get_if<std::shared_ptr<immutable::pg>>(&entry->second.pg);
    if (!local || !*local) return done(-ENOTSUP);
    auto replica = *local;
    replica->migration_read(request, response, std::move(done));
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
    const auto pool_id = request->pool_id(), pg_id = request->pg_id();
    const auto fail = [response, done](int rc) {
        response->set_state(rc);
        response->set_not_admitted(true);
        done->Run();
    };
    with_local_pg(pool_id, pg_id, err::PG_NOT_FOUND,
      [request = std::move(request), response, done, fail](instance& entry, routed_shard) mutable {
        auto* local = std::get_if<std::shared_ptr<mutable_pg>>(&entry);
        if (!local || !*local) return fail(err::PG_NOT_FOUND);
        auto pg = *local;
        if (const auto rc = pg->request_status()) {
            if (rc == err::PG_NOT_LEADER) pg->observe_leader(*response->mutable_leader());
            return fail(rc);
        }
        auto* request_ptr = request.get();
        auto* ring_done = new ring_write_done(std::move(request), done);
        pg->process(request_ptr, response, ring_done);
      }, fail);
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
    auto raft = find_local_peer_raft(request->pool_id(), request->pg_id());
    if (!raft) return fail(err::PG_NOT_FOUND);
    if (const auto state = raft_state_to_errno(raft->raft_get_op_state()); state) return fail(state);
    raft->handle(request, response, done);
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
        int pending;
        google::protobuf::Closure* done;
        std::vector<msg_appendentries_t> messages;
        std::vector<msg_appendentries_response_t*> replies;
        void finish(int) override {}
        void finish_del(int) override {
            if (--pending != 0) return;
            done->Run();
            delete this;
        }
    };
    auto* batch = new heartbeat_batch(request->heartbeats_size(), done);
    for (auto& reply : batch->replies) reply = response->add_meta();
    for (int i = 0; i < request->heartbeats_size(); ++i) {
        const auto& beat = request->heartbeats(i);
        auto raft = find_local_peer_raft(beat.pool_id(), beat.pg_id());
        const auto state = raft ? raft_state_to_errno(raft->raft_get_op_state()) : err::PG_NOT_FOUND;
        if (state) {
            batch->replies[i]->set_node_id(_node_id);
            batch->replies[i]->set_success(state);
            batch->complete(state);
        } else {
            raft->handle_heartbeat(beat, batch->messages[i], batch->replies[i], batch);
        }
    }
    batch->complete(0);
}
