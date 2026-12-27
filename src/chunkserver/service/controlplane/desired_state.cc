#include "service/controlplane/controlplane.h"
#include "service/controlplane/pg_lifecycle.h"
#include "transport/rpc/connect_cache.h"
#include "error.h"

#include <algorithm>
#include <set>

namespace {
constexpr int pg_remapped = 1 << 4;

bool has_member(const google::protobuf::RepeatedField<int32_t>& members, int id) {
    return std::find(members.begin(), members.end(), id) != members.end();
}

struct membership_complete : utils::context {
    explicit membership_complete(std::function<void(int)> done) : done(std::move(done)) {}
    void finish(int rc) override { done(rc); }
    std::function<void(int)> done;
};
}

bool controlplane::process_osd_map(const msg::GetOsdMapResponse& response) {
    if (response.errorcode() != msg::OsdMapErrorCode::ok || response.osdmapversion() < _osd_version) return false;
    auto snapshot = std::atomic_load_explicit(&_routing, std::memory_order_acquire);
    const osd_map empty;
    const auto& old = snapshot ? *snapshot : empty;
    osd_map updated;
    for (const auto& wire : response.osds()) {
        pg::osd_info_t peer{wire.osdid(), wire.isin(), wire.isup(), wire.ispendingcreate(), {}, wire.address()};
        for (const auto& [shard, endpoint] : wire.sharded_ports()) {
            pg::core_shard_map route{endpoint.port(), endpoint.coreid(), shard};
            for (const auto& typed : endpoint.endpoints()) {
                if (typed.transport() != msg::ENDPOINT_TRANSPORT_TCP &&
                    typed.transport() != msg::ENDPOINT_TRANSPORT_RDMA) continue;
                const auto type = typed.transport() == msg::ENDPOINT_TRANSPORT_TCP ?
                  msg::transport_type::tcp : msg::transport_type::rdma;
                route.endpoints.push_back({type, typed.address(),
                  typed.port() <= UINT16_MAX ? static_cast<uint16_t>(typed.port()) : uint16_t{0}});
            }
            if (endpoint.endpoints_size() && route.endpoints.empty())
                route.endpoints.push_back({msg::transport_type::tcp, {}, 0});
            if (!route.endpoints.empty() || (!peer.address.empty() && route.port > 0 && route.port <= UINT16_MAX))
                peer.sharded_ports.emplace(shard, std::move(route));
        }
        updated.emplace(peer.node_id, std::move(peer));
    }

    for (const auto& [id, previous] : old) {
        auto peer = updated.find(id);
        if (_connections && id != _id && previous.isup && (peer == updated.end() || !peer->second.isup)) {
            _connections->forget_endpoint(id);
        } else if (_connections && id != _id && previous.isup && peer != updated.end()) {
            for (const auto& [shard, route] : previous.sharded_ports) {
                if (!peer->second.sharded_ports.contains(shard))
                    _connections->forget_endpoint(shard, id);
            }
        }
    }
    for (const auto& [id, peer] : updated) {
        if (!_connections || id == _id || !peer.isup) continue;
        const auto previous = old.find(id);
        for (const auto& [shard, route] : peer.sharded_ports) {
            const auto key = std::pair{id, shard};
            if (previous != old.end() && previous->second.isup &&
                previous->second.address == peer.address) {
                const auto existing = previous->second.sharded_ports.find(shard);
                if (existing != previous->second.sharded_ports.end() &&
                    existing->second.port == route.port && existing->second.endpoints == route.endpoints &&
                    !_retry_connections.erase(key)) continue;
            }
            auto done = [weak = weak_from_this(), key](bool ok) {
                if (auto self = weak.lock(); self && !ok) {
                    self->post([weak, key] {
                        if (auto owner = weak.lock(); owner && !owner->_quiescing) {
                            owner->_retry_connections.insert(key);
                        }
                    });
                }
            };
            if (route.endpoints.empty()) {
                _connections->update_endpoint(shard, id, peer.address, route.port, std::move(done));
            } else {
                _connections->update_endpoint(shard, id, route.endpoints, std::move(done));
            }
        }
    }

    _osd_version = response.osdmapversion();
    std::atomic_store_explicit(&_routing, std::make_shared<const osd_map>(std::move(updated)),
                               std::memory_order_release);
    return true;
}

std::pair<std::string, int> controlplane::get_osd_addr(int id, uint32_t shard) const {
    auto routes = std::atomic_load_explicit(&_routing, std::memory_order_acquire);
    if (!routes) return {};
    const auto peer = routes->find(id);
    if (peer == routes->end()) return {};
    const auto endpoint = peer->second.sharded_ports.find(shard);
    if (endpoint == peer->second.sharded_ports.end()) return {};
    return {peer->second.address, endpoint->second.port};
}

std::optional<std::vector<pg::osd_info_t>> controlplane::members(
  const google::protobuf::RepeatedField<int32_t>& ids, uint32_t shard) const {
    auto snapshot = std::atomic_load_explicit(&_routing, std::memory_order_acquire);
    if (!snapshot && !ids.empty()) return std::nullopt;
    std::vector<pg::osd_info_t> peers;
    peers.reserve(ids.size());
    for (const auto id : ids) {
        const auto osd = snapshot->find(id);
        if (osd == snapshot->end() || !osd->second.sharded_ports.contains(shard)) return std::nullopt;
        peers.push_back(osd->second);
    }
    return peers;
}

void controlplane::finish_pool(int pool, int rc) {
    auto& state = _pools.at(pool);
    state.failed |= rc != 0;
    if (--state.pending != 0 || state.failed) return;
    if (state.removed) _pools.erase(pool);
    else state.applied = state.observed;
}

void controlplane::remove_pg(int pool, uint64_t pg) {
    ++_pools.at(pool).pending;
    ++_pg_operations;
    _observed_pgs.at({pool, pg}).deleting = true;
    ++_observation_generation;
    _pm->delete_partition(pool, pg,
      [this, pool, pg](void*, int rc) {
        post([this, pool, pg, rc] {
            auto observed = _observed_pgs.find({pool, pg});
            if (!rc) {
                observed->second.local.reset();
                observed->second.leader.reset();
                observed->second.sealed_epoch = 0;
                observed->second.retired_epoch = 0;
            }
            observed->second.deleting = false;
            if (!observed->second.local && !observed->second.leader &&
                !observed->second.membership && !observed->second.frozen_shard && !observed->second.target_completion)
                _observed_pgs.erase(observed);
            ++_observation_generation;
            --_pg_operations;
            finish_pool(pool, rc);
        });
      }, nullptr);
}

void controlplane::process_pg_map(const msg::GetPgMapResponse& response) {
    std::vector<int> removed;
    for (const auto& [id, state] : _pools) {
        if (!state.pending && !response.errorcode().contains(id)) removed.push_back(id);
    }
    for (const auto id : removed) {
        auto& state = _pools.at(id);
        state.pending = 1;
        state.failed = false;
        state.removed = true;
        std::vector<uint64_t> remove;
        for (auto it = _observed_pgs.lower_bound({id, 0});
             it != _observed_pgs.end() && it->first.first == static_cast<uint64_t>(id);) {
            const auto observed = it++;
            if (observed->second.target_completion) {
                observed->second.target_completion.reset();
                ++_observation_generation;
                if (!observed->second.local && !observed->second.leader && !observed->second.membership &&
                    !observed->second.frozen_shard && !observed->second.deleting) {
                    _observed_pgs.erase(observed);
                    continue;
                }
            }
            if (observed->second.local) remove.push_back(observed->first.second);
        }
        for (const auto pg : remove) remove_pg(id, pg);
        finish_pool(id, 0);
    }
    for (const auto& [id, result] : response.errorcode()) {
        if (result != msg::GetPgMapErrorCode::pgMapGetOk) continue;
        const auto map = response.pgs().find(id);
        const auto version = response.poolid_pgmapversion().find(id);
        if (map == response.pgs().end() || version == response.poolid_pgmapversion().end()) continue;
        auto& state = _pools[id];
        if (state.pending || version->second < state.observed || version->second <= state.applied) continue;
        state.observed = version->second;
        state.pending = 1; // Keeps synchronous callbacks from finishing a partially dispatched batch.
        state.failed = false;
        state.removed = false;
        const auto& layout = map->second;
        const auto& policy = layout.replication();
        auto selected = pg::storage_policy::immutable_all;
        uint32_t width = 3;
        bool valid = true;
        if (policy.has_erasure()) {
            const auto& ec = policy.erasure();
            selected = pg::ec_policy(ec.data(), ec.parity());
            valid = policy.version() == 3 && policy.replicas() == 0 && policy.write_acks() == 0 &&
                    ec.version() == 1 && selected != pg::storage_policy::mutable_raft;
            width = ec.data() + ec.parity();
        } else if (layout.has_replication()) {
            const bool quorum = policy.version() == 2 && policy.replicas() == 3 && policy.write_acks() == 2;
            const bool all_replicas = policy.version() == 1 && policy.replicas() >= 1 && policy.replicas() <= 3 &&
                                      policy.replicas() == policy.write_acks();
            valid = quorum || all_replicas;
            if (quorum) selected = pg::storage_policy::immutable_quorum;
            width = policy.replicas();
        }
        if (!valid) {
            finish_pool(id, -ENOTSUP);
            continue;
        }
        for (const auto& info : layout.pi()) {
            const bool immutable = info.mode() == msg::IMMUTABLE;
            if ((!immutable && (info.mode() != msg::MUTABLE || layout.has_replication())) ||
                (immutable && (uint32_t(info.osdid_size()) != width ||
                  std::any_of(info.osdid().begin(), info.osdid().end(), [](int id) { return id <= 0; }) ||
                  std::set<int>(info.osdid().begin(), info.osdid().end()).size() != width))) {
                state.failed = true;
                continue;
            }
            reconcile_pg(id, info, immutable ? selected : pg::storage_policy::mutable_raft);
        }
        finish_pool(id, 0);
    }
}

void controlplane::reconcile_pg(int pool, const msg::PGInfo& info, pg::storage_policy policy) {
    const uint64_t pg = info.pgid();
    const auto found = _observed_pgs.find({pool, pg});
    const auto* local = found != _observed_pgs.end() && found->second.local ? &*found->second.local : nullptr;
    const bool exists = local != nullptr;
    const bool remapped = (info.state() & pg_remapped) != 0;
    const bool immutable = info.mode() == msg::IMMUTABLE;
    const auto epoch = info.placement_epoch();
    if (immutable && (remapped || info.newosdid_size() || info.confirmed_membership_index() ||
        !epoch)) {
        _pools.at(pool).failed = true;
        return;
    }
    const bool current_member = has_member(info.osdid(), _id);
    if (immutable && local && (!local->immutable || local->placement_epoch > epoch)) {
        _pools.at(pool).failed = true;
        return;
    }
    if (immutable && epoch > ::pg::fixed_placement_epoch) {
        if (local && local->version > info.version()) {
            _pools.at(pool).failed = true;
            return;
        }
        if ((current_member && (!local || local->placement_epoch != epoch)) || (!current_member && local))
            return select_migrated_pg(pool, info, policy, current_member);
    }
    if (info.has_migration_work()) {
        const auto& work = info.migration_work();
        const auto& targets = work.target_members();
        if (!immutable || !epoch || work.target_epoch() <= epoch || work.target_epoch() - epoch != 1 ||
            work.permit().size() != 32 || targets.size() != info.osdid_size() ||
            std::any_of(targets.begin(), targets.end(), [](int id) { return id <= 0; }) ||
            std::set<int>(targets.begin(), targets.end()).size() != static_cast<size_t>(targets.size()) ||
            std::equal(targets.begin(), targets.end(), info.osdid().begin(), info.osdid().end()) ||
            (work.retire_source() && !current_member) ||
            (work.activate_target() && (!has_member(targets, _id) || (current_member && !work.retire_source()))) ||
            (current_member ? !info.seal_source() : !has_member(targets, _id))) {
            _pools.at(pool).failed = true;
            return;
        }
        if (!current_member) {
            ++_pools.at(pool).pending;
            ++_pg_operations;
            _pm->stage_migration(pool, pg, info.coreindex(), {info.osdid().begin(), info.osdid().end()},
              {work.target_epoch(), {targets.begin(), targets.end()}, work.permit()}, policy, work.activate_target(),
              [this, pool](void*, int rc) {
                post([this, pool, rc] {
                    --_pg_operations;
                    finish_pool(pool, rc);
                });
              });
            return;
        }
    }
    if (info.seal_source()) {
        if (!immutable || !current_member) {
            _pools.at(pool).failed = true;
            return;
        }
        return seal_pg(pool, info, local);
    }
    if (!current_member && !(remapped && has_member(info.newosdid(), _id))) {
        if (exists && info.version() >= local->version) remove_pg(pool, pg);
        return;
    }
    if (exists && local->version > info.version()) return;
    if (exists && local->active && local->version == info.version() && local->immutable == immutable &&
        local->policy == policy && (!immutable || (local->shard == info.coreindex() &&
        std::equal(local->osds.begin(), local->osds.end(), info.osdid().begin(), info.osdid().end())))) return;

    auto current = members(info.osdid(), info.coreindex());
    if (!current) {
        _pools.at(pool).failed = true;
        return;
    }

    ++_pools.at(pool).pending;
    ++_pg_operations;
    const bool change_membership = remapped && current_member && exists;
    const auto& applied_members = change_membership ? info.newosdid() : info.osdid();
    pg::pg_info_type target{pg, info.version(), true, {applied_members.begin(), applied_members.end()},
                            info.coreindex(), immutable, policy, epoch};
    auto done = [this, pool, pg, target = std::move(target)](int rc) mutable {
        post([this, pool, pg, target = std::move(target), rc]() mutable {
            --_pg_operations;
            if (!rc) {
                _observed_pgs[{pool, pg}].local = std::move(target);
                ++_observation_generation;
            }
            finish_pool(pool, rc);
        });
    };
    if (!exists) {
        start_pg_creation(pool, pg, info.coreindex(), std::move(*current), policy, std::move(done));
        return;
    }
    if (immutable || local->immutable) {
        _pm->refresh_pg_peer_endpoints(pool, pg, info.coreindex(), std::move(*current),
          [done = std::move(done)](void*, int rc) mutable { done(rc); }, nullptr, policy, epoch);
        return;
    }

    auto next = change_membership ? members(info.newosdid(), info.coreindex()) :
                           std::optional<std::vector<pg::osd_info_t>>{};
    if (change_membership && !next) return done(-ENODEV);
    if (next) {
        // Recovery may need to reach peers in either configuration before activation.
        auto& refresh = *current;
        for (const auto& peer : *next) {
            auto existing = std::find_if(refresh.begin(), refresh.end(),
              [&peer](const auto& value) { return value.node_id == peer.node_id; });
            if (existing == refresh.end()) refresh.push_back(peer);
        }
    }

    auto apply = [this, pool, pg, next = std::move(next), done = std::move(done)](int rc) mutable {
        post([this, pool, pg, rc, next = std::move(next), done = std::move(done)]() mutable {
            if (rc || !next || _quiescing) return done(rc ? rc : (_quiescing && next ? -ESHUTDOWN : 0));
            _pm->change_pg_membership(pool, pg, std::move(*next), new membership_complete(std::move(done)));
        });
    };
    if (local->active) return apply(0);
    _pm->refresh_pg_peer_endpoints(pool, pg, info.coreindex(), std::vector(*current),
      [this, pool, pg, apply = std::move(apply)](void*, int rc) mutable {
        post([this, pool, pg, rc, apply = std::move(apply)]() mutable {
            if (rc || _quiescing) return apply(rc ? rc : -ESHUTDOWN);
            _pm->active_partition(pool, pg, [apply = std::move(apply)](void*, int rc) mutable {
                apply(rc);
            }, nullptr);
        });
      }, nullptr);
}

void controlplane::select_migrated_pg(int pool, const msg::PGInfo& info, pg::storage_policy policy, bool member) {
    const uint64_t pg = info.pgid();
    std::vector<int32_t> layout;
    if (member) layout.assign(info.osdid().begin(), info.osdid().end());
    ++_pools.at(pool).pending;
    ++_pg_operations;
    _pm->select_migrated(pool, pg, info.coreindex(), info.placement_epoch(), std::move(layout), policy,
      [this, pool, pg, info, policy, member](void*, int rc) {
        post([this, pool, pg, info, policy, member, rc] {
            --_pg_operations;
            if (!rc) {
                const auto key = std::pair<uint64_t, uint64_t>{pool, pg};
                auto& observed = _observed_pgs[key];
                observed = {};
                if (member) {
                    observed.local = ::pg::pg_info_type{pg, info.version(), !info.seal_source(),
                        {info.osdid().begin(), info.osdid().end()}, info.coreindex(), true, policy, info.placement_epoch()};
                } else {
                    _observed_pgs.erase(key);
                }
                ++_observation_generation;
                if (!_quiescing) reconcile_pg(pool, info, policy);
            }
            finish_pool(pool, rc);
        });
      });
}

void controlplane::seal_pg(int pool, const msg::PGInfo& info, const pg::pg_info_type* local) {
    const uint64_t pg = info.pgid();
    const auto epoch = info.placement_epoch();
    const auto shard = info.coreindex();
    if (!local || !local->immutable || local->shard != shard || local->version > info.version() ||
        local->placement_epoch != epoch ||
        !std::equal(local->osds.begin(), local->osds.end(), info.osdid().begin(), info.osdid().end())) {
        _pools.at(pool).failed = true;
        return;
    }
    if (!info.has_migration_work() && _observed_pgs.at({pool, pg}).sealed_epoch == epoch) return;
    const bool retire = info.has_migration_work() && info.migration_work().retire_source();
    const bool activate = info.has_migration_work() && info.migration_work().activate_target();
    std::optional<::pg::migration_grant> grant;
    if (info.has_migration_work()) {
        const auto& work = info.migration_work();
        grant = ::pg::migration_grant{work.target_epoch(), {work.target_members().begin(), work.target_members().end()},
                                       work.permit()};
    }
    std::optional<::pg::migration_grant> stage;
    if ((!retire || activate) && grant && std::find(grant->targets.begin(), grant->targets.end(), _id) != grant->targets.end())
        stage = grant;
    std::vector<int32_t> sources{info.osdid().begin(), info.osdid().end()};
    ++_pools.at(pool).pending;
    ++_pg_operations;
    const auto finish = [this, pool](int rc) {
        --_pg_operations;
        finish_pool(pool, rc);
    };
    _pm->fence_immutable(pool, pg, shard, epoch, retire, sources, std::move(grant),
      [this, pool, pg, epoch, shard, retire, activate, policy = local->policy, sources,
       stage = std::move(stage), finish](void*, int rc) mutable {
        post([this, pool, pg, epoch, shard, retire, activate, policy, sources = std::move(sources),
              stage = std::move(stage), finish, rc]() mutable {
            if (!rc) {
                auto& observed = _observed_pgs.at({pool, pg});
                observed.sealed_epoch = epoch;
                if (retire) observed.retired_epoch = epoch;
                observed.frozen_shard = shard;
                ++_observation_generation;
            }
            if (rc || !stage) return finish(rc);
            if (_quiescing) return finish(-ESHUTDOWN);
            _pm->stage_migration(pool, pg, shard, std::move(sources), std::move(*stage), policy, activate,
              [this, finish](void*, int stage_rc) {
                post([finish, stage_rc] { finish(stage_rc); });
              });
        });
      });
}

void controlplane::start_pg_creation(uint64_t pool, uint64_t pg, uint32_t shard,
                                      std::vector<pg::osd_info_t> peers, pg::storage_policy policy, callback done) {
    const auto key = std::pair{pool, pg};
    if (!_creating.insert(key).second) return done(-EBUSY);
    _pm->create_partition(pool, pg, shard, std::move(peers),
      [this, key, done = std::move(done)](void*, int rc) mutable {
        post([this, key, done = std::move(done), rc] {
            _creating.erase(key);
            done(rc);
        });
      }, nullptr, policy);
}

void controlplane::initialize_management(const msg::InitializeOSDRequest& request, msg::OSDControlAck& reply,
                                          management_done done) {
    if (_quiescing)
        return done({grpc::StatusCode::FAILED_PRECONDITION, "Monitor-driven initialization is unavailable"});
    if (!request.has_config() || request.config().revision() < 0)
        return done({grpc::StatusCode::INVALID_ARGUMENT, "missing or invalid bootstrap configuration"});
    accept_management_fence(request.fence(), request.osd_id(),
      [this, &request, &reply, done = std::move(done)](grpc::Status status) {
        done(status.ok() ? initialize_after_fence(request, reply) : std::move(status));
      });
}

grpc::Status controlplane::initialize_after_fence(const msg::InitializeOSDRequest& request, msg::OSDControlAck& reply) {
    if (_quiescing)
        return {grpc::StatusCode::FAILED_PRECONDITION, "Monitor-driven initialization is unavailable"};
    if (_id < 0) {
        const auto& snapshot = request.config();
        const chunkserver::config::snapshot_state::values desired{
            snapshot.values().begin(), snapshot.values().end()};
        const auto rc = _config_state.receive(snapshot.revision(), desired,
            [this, &snapshot](auto& effective) { return _apply_config(snapshot, effective); });
        if (rc) return {grpc::StatusCode::INVALID_ARGUMENT, "bootstrap configuration rejected"};
        _id = request.osd_id();
    }
    reply.set_accepted_revision(_config_state.applied());
    return grpc::Status::OK;
}

void controlplane::apply_management(const msg::OSDDesiredState& request, msg::OSDControlAck& reply,
                                     management_done done) {
    if (!_booted || _quiescing)
        return done({grpc::StatusCode::FAILED_PRECONDITION, "OSD is not accepting desired state"});
    if (request.revision() <= 0 || !request.has_config() || !request.has_osd_map() ||
        !request.has_pg_map() || request.config().revision() > request.revision())
        return done({grpc::StatusCode::INVALID_ARGUMENT, "incomplete desired state"});
    accept_management_fence(request.fence(), _id,
      [this, &request, &reply, done = std::move(done)](grpc::Status status) {
        done(status.ok() ? apply_after_fence(request, reply) : std::move(status));
      });
}

grpc::Status controlplane::apply_after_fence(const msg::OSDDesiredState& request, msg::OSDControlAck& reply) {
    if (!_booted || _quiescing)
        return {grpc::StatusCode::FAILED_PRECONDITION, "OSD is not accepting desired state"};
    if (request.revision() < _desired_revision)
        return {grpc::StatusCode::FAILED_PRECONDITION, "stale desired state"};

    const auto& snapshot = request.config();
    const chunkserver::config::snapshot_state::values desired{
        snapshot.values().begin(), snapshot.values().end()};
    const auto rc = _config_state.receive(snapshot.revision(), desired,
        [this, &snapshot](auto& effective) { return _apply_config(snapshot, effective); });
    if (rc || !process_osd_map(request.osd_map()))
        return {grpc::StatusCode::FAILED_PRECONDITION, "configuration or OSD map rejected"};

    _desired_revision = request.revision();
    acknowledge_membership(request.pg_map());
    process_pg_map(request.pg_map());
    const auto& versions = request.pg_map().poolid_pgmapversion();
    bool applied = !_pg_operations && _config_state.applied() == snapshot.revision();
    for (const auto& [pool, state] : _pools) {
        const auto version = versions.find(pool);
        applied &= !state.pending && !state.failed && version != versions.end() &&
                   state.applied == version->second;
    }
    if (applied && _pools.size() == versions.size()) _applied_desired_revision = _desired_revision;
    reply.set_accepted_revision(_desired_revision);
    return grpc::Status::OK;
}
