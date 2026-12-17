// SPDX-License-Identifier: MulanPSL-2.0
#include "service/controlplane/controlplane.h"
#include "transport/rpc/connect_cache.h"

#include "service/controlplane/pg_lifecycle.h"
#include "error.h"

#include <algorithm>
#include <charconv>
#include <fcntl.h>
#include <grpc/support/time.h>
#include <grpcpp/server_builder.h>
#include <unistd.h>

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

void controlplane::load_pgs() {
    for (auto& recovered : _pm->take_recovered_pgs()) {
        for (auto& [pool, entries] : recovered) {
            _pools.try_emplace(pool);
            for (auto& entry : entries) {
                _observed_pgs[{pool, entry.pg_id}].local = std::move(entry);
                ++_observation_generation;
            }
        }
    }
}

int controlplane::publish_inventory(const std::string& address,
                                    const std::map<uint32_t, pg::core_shard_map>& ports,
                                    const std::string& host) {
    char hostname[256]{};
    if (host.empty() && ::gethostname(hostname, sizeof(hostname)) != 0) return -errno;
    _inventory.set_host(host.empty() ? hostname : host);
    _inventory.set_data_address(address);
    for (const auto& [shard, endpoint] : ports) {
        auto& published = (*_inventory.mutable_endpoints())[shard];
        published.set_coreid(endpoint.core_id);
        published.set_port(endpoint.port);
        for (const auto& address : endpoint.endpoints) {
            auto* typed = published.add_endpoints();
            typed->set_transport(address.transport == msg::transport_type::tcp ?
              msg::ENDPOINT_TRANSPORT_TCP : msg::ENDPOINT_TRANSPORT_RDMA);
            typed->set_address(address.address);
            typed->set_port(address.port);
        }
    }
    _booted = true;
    SPDK_NOTICELOG("osd %d is booted\n", _id);
    return 0;
}

void controlplane::post(std::function<void()> work) {
    if (spdk_get_thread() == _owner) return work();
    auto delivery = std::make_unique<std::function<void()>>(std::move(work));
    const int rc = spdk_thread_send_msg(_owner, [](void* arg) {
        std::unique_ptr<std::function<void()>> callback(static_cast<std::function<void()>*>(arg));
        (*callback)();
    }, delivery.get());
    if (!rc) delivery.release();
    else {
        std::lock_guard lock(_delivery_mutex);
        _deliveries.push_back(std::move(*delivery));
    }
}

void controlplane::stop(std::function<void()> done) {
    quiesce();
    for (auto& [_, pg] : _observed_pgs) {
        if (pg.membership && pg.membership->acknowledge) pg.membership->acknowledge(false);
        pg.membership.reset();
    }
    _on_stop = std::move(done);
}

int controlplane::poll() {
    std::deque<std::function<void()>> deliveries;
    {
        std::lock_guard lock(_delivery_mutex);
        deliveries.swap(_deliveries);
    }
    for (auto& work : deliveries) work();
    if (_on_stop && !_pg_operations) {
        _owner_poller.unregister_poller();
        std::exchange(_on_stop, {})();
        return SPDK_POLLER_BUSY;
    }
    if (_quiescing || _id < 0 || !_start_assigned_osd) return SPDK_POLLER_IDLE;
    std::exchange(_start_assigned_osd, {})(_id);
    return SPDK_POLLER_BUSY;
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
            }
            observed->second.deleting = false;
            if (!observed->second.local && !observed->second.leader &&
                !observed->second.membership && !observed->second.frozen_shard)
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
             it != _observed_pgs.end() && it->first.first == static_cast<uint64_t>(id); ++it) {
            if (it->second.local) remove.push_back(it->first.second);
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
        for (const auto& info : map->second.pi()) reconcile_pg(id, info);
        finish_pool(id, 0);
    }
}

void controlplane::reconcile_pg(int pool, const msg::PGInfo& info) {
    const uint64_t pg = info.pgid();
    const auto found = _observed_pgs.find({pool, pg});
    const auto* local = found != _observed_pgs.end() && found->second.local ? &*found->second.local : nullptr;
    const bool exists = local != nullptr;
    const bool remapped = (info.state() & pg_remapped) != 0;
    const bool immutable = info.mode() == msg::IMMUTABLE;
    if (immutable && remapped) {
        _pools.at(pool).failed = true;
        return;
    }
    const bool current_member = has_member(info.osdid(), _id);
    if (!current_member && !(remapped && has_member(info.newosdid(), _id))) {
        if (exists && info.version() >= local->version) remove_pg(pool, pg);
        return;
    }
    if (exists && local->version > info.version()) return;
    if (exists && local->active && local->version == info.version()) return;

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
                            info.coreindex(), immutable};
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
        start_pg_creation(pool, pg, info.coreindex(), 0, std::move(*current), immutable, std::move(done));
        return;
    }
    if (immutable) {
        _pm->refresh_pg_peer_endpoints(pool, pg, info.coreindex(), std::move(*current),
          [done = std::move(done)](void*, int rc) mutable { done(rc); }, nullptr);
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

void controlplane::start_pg_creation(uint64_t pool, uint64_t pg, uint32_t shard, int64_t revision,
                                      std::vector<pg::osd_info_t> peers, bool immutable, callback done) {
    const auto key = std::pair{pool, pg};
    if (!_creating.insert(key).second) return done(-EBUSY);
    _pm->create_partition(pool, pg, shard, std::move(peers), revision,
      [this, key, done = std::move(done)](void*, int rc) mutable {
        post([this, key, done = std::move(done), rc] {
            _creating.erase(key);
            done(rc);
        });
      }, nullptr, immutable);
}

void controlplane::notify_leader(pg_leader_elected event, callback done) {
    post([this, self = shared_from_this(), event = std::move(event), done = std::move(done)]() mutable {
        if (!_quiescing) {
            _observed_pgs[{event.pool_id, event.pg_id}].leader = std::move(event);
            ++_observation_generation;
        }
        if (done) done(_quiescing ? -ESHUTDOWN : 0);
    });
}

void controlplane::notify_membership(pg_membership_changed event, pg_event_handlers::acknowledge ack) {
    post([weak = weak_from_this(), event = std::move(event), ack = std::move(ack)]() mutable {
        auto owner = weak.lock();
        if (!owner || owner->_quiescing || event.result || !event.committed_index) {
            if (ack) ack(false);
            return;
        }
        const auto key = std::pair{event.pool_id, event.pg_id};
        auto& pending = owner->_observed_pgs[key].membership;
        if (pending) {
            if (pending->committed.committed_index >= event.committed_index) {
                if (ack) ack(false);
                return;
            }
            if (pending->acknowledge) pending->acknowledge(false);
        }
        pending = membership_observation{std::move(event), std::move(ack)};
        ++owner->_observation_generation;
    });
}

void controlplane::forget_observed_leader(uint64_t pool, uint64_t pg) {
    auto observed = _observed_pgs.find({pool, pg});
    if (observed == _observed_pgs.end() || !observed->second.leader) return;
    observed->second.leader.reset();
    if (!observed->second.local && !observed->second.membership &&
        !observed->second.frozen_shard && !observed->second.deleting)
        _observed_pgs.erase(observed);
    ++_observation_generation;
}

void controlplane::acknowledge_membership(const msg::GetPgMapResponse& map) {
    const auto complete = [this](auto it, bool confirmed) {
        auto done = std::move(it->second.membership->acknowledge);
        it->second.membership.reset();
        if (!it->second.local && !it->second.leader && !it->second.frozen_shard && !it->second.deleting)
            _observed_pgs.erase(it);
        ++_observation_generation;
        if (done) done(confirmed);
    };
    for (auto it = _observed_pgs.begin(); it != _observed_pgs.end();) {
        const auto pending = it++;
        if (pending->second.membership && !map.pgs().contains(pending->first.first) &&
            !map.errorcode().contains(pending->first.first)) complete(pending, false);
    }
    for (const auto& [pool, entries] : map.pgs()) {
        for (const auto& pg : entries.pi()) {
            const auto key = std::pair<uint64_t, uint64_t>{pool, pg.pgid()};
            auto pending = _observed_pgs.find(key);
            if (pending == _observed_pgs.end() || !pending->second.membership) continue;
            const auto& proof = pending->second.membership->committed;
            if (pg.confirmed_membership_index() < proof.committed_index) continue;
            if (pg.confirmed_membership_index() > proof.committed_index) {
                complete(pending, false);
                continue;
            }
            if (pg.osdid_size() == static_cast<int>(proof.members.size()) &&
                std::is_permutation(pg.osdid().begin(), pg.osdid().end(), proof.members.begin()))
                complete(pending, true);
        }
    }
}

std::shared_ptr<const pg_event_handlers> controlplane::events() {
    auto handlers = std::make_shared<pg_event_handlers>();
    handlers->leader_elected = [weak = weak_from_this()](pg_leader_elected event) {
        if (auto self = weak.lock()) self->notify_leader(std::move(event));
    };
    handlers->leadership_lost = [weak = weak_from_this()](uint64_t pool, uint64_t pg) {
        if (auto self = weak.lock()) self->post([weak, pool, pg] {
            if (auto owner = weak.lock()) owner->forget_observed_leader(pool, pg);
        });
    };
    handlers->membership_changed = [weak = weak_from_this()](
        pg_membership_changed event, pg_event_handlers::acknowledge ack) {
        if (auto self = weak.lock()) self->notify_membership(std::move(event), std::move(ack));
        else if (ack) ack(false);
    };
    handlers->immutable_frozen = [weak = weak_from_this()](uint64_t pool, uint64_t pg, uint32_t shard) {
        if (auto self = weak.lock()) self->post([weak, pool, pg, shard] {
            if (auto owner = weak.lock(); owner && !owner->_quiescing) {
                owner->_observed_pgs[{pool, pg}].frozen_shard = shard;
                ++owner->_observation_generation;
            }
        });
    };
    handlers->recovered_membership = [weak = weak_from_this()](pg_membership_changed event) {
        if (auto self = weak.lock()) self->notify_membership(std::move(event), {});
    };
    return handlers;
}

struct controlplane::management_call {
    virtual ~management_call() = default;
    virtual void proceed(bool) = 0;
};

template<class Request, class Reply>
struct controlplane::management_unary final : management_call {
    using binding = void (msg::OSDControlService::AsyncService::*)(grpc::ServerContext*, Request*,
        grpc::ServerAsyncResponseWriter<Reply>*, grpc::CompletionQueue*, grpc::ServerCompletionQueue*, void*);
    using answer = grpc::Status (controlplane::*)(const Request&, Reply&);

    management_unary(controlplane& owner, binding accept, answer handle)
      : owner(owner), accept(accept), handle(handle), writer(&context) {
        (owner.*accept)(&context, &request, &writer, owner._management_queue.get(),
                        owner._management_queue.get(), this);
    }

    void proceed(bool ok) override {
        if (!ok || finishing) {
            delete this;
            return;
        }
        new management_unary(owner, accept, handle);
        finishing = true;
        writer.Finish(reply, (owner.*handle)(request, reply), this);
    }

    controlplane& owner;
    binding accept;
    answer handle;
    grpc::ServerContext context;
    Request request;
    Reply reply;
    grpc::ServerAsyncResponseWriter<Reply> writer;
    bool finishing{};
};

void controlplane::arm_management_calls() {
    using service = msg::OSDControlService::AsyncService;
    new management_unary<msg::OSDInfoRequest, msg::OSDInfoReply>(
        *this, &service::RequestGetInfo, &controlplane::get_management_info);
    new management_unary<msg::OSDStatusRequest, msg::OSDStatusReply>(
        *this, &service::RequestGetStatus, &controlplane::get_management_status);
    new management_unary<msg::InitializeOSDRequest, msg::OSDControlAck>(
        *this, &service::RequestInitialize, &controlplane::initialize_management);
    new management_unary<msg::OSDDesiredState, msg::OSDControlAck>(
        *this, &service::RequestApplyDesiredState, &controlplane::apply_management);
}

grpc::Status controlplane::get_management_info(const msg::OSDInfoRequest&, msg::OSDInfoReply& reply) {
    reply = _inventory;
    return grpc::Status::OK;
}

namespace {
int64_t management_clock_ms() noexcept {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}
}

grpc::Status controlplane::get_management_status(const msg::OSDStatusRequest& request, msg::OSDStatusReply& reply) {
    reply.set_startup_id(_inventory.startup_id());
    reply.set_osd_id(_id);
    reply.set_applied_config_revision(_config_state.applied());
    reply.set_applied_revision(_applied_desired_revision);
    if (_config_state.received() >= 0) {
        auto* config = reply.mutable_config_status();
        config->set_instance("osd." + std::to_string(_id));
        config->set_received_revision(_config_state.received());
        config->set_applied_revision(_config_state.applied());
        const auto& effective = _config_state.effective();
        config->mutable_effective()->insert(effective.begin(), effective.end());
        for (const auto& key : _config_state.pending()) config->add_restart_required(key);
    }
    bool ready = _booted && !_quiescing;
    const auto now = management_clock_ms();
    observability::client_io_counters cumulative;
    for (uint32_t shard = 0; shard < _management_shards.size(); ++shard) {
        const auto& observation = *_management_shards[shard];
        auto* status = reply.add_shards();
        status->set_shard_id(shard);
        const std::lock_guard lock(observation.sample_mutex);
        status->set_progress(observation.progress);
        const auto last = observation.last_progress_ms;
        cumulative.read_ios += observation.client_io.read_ios;
        cumulative.read_bytes += observation.client_io.read_bytes;
        cumulative.write_ios += observation.client_io.write_ios;
        cumulative.write_bytes += observation.client_io.write_bytes;
        status->set_ready(last != 0 && now - last < 3000);
        ready &= status->ready();
    }
    reply.set_ready(ready);
    if (ready) {
        auto* counters = reply.mutable_cumulative_io();
        counters->set_read_ios(cumulative.read_ios);
        counters->set_read_bytes(cumulative.read_bytes);
        counters->set_write_ios(cumulative.write_ios);
        counters->set_write_bytes(cumulative.write_bytes);
    }
    reply.set_observation_generation(_observation_generation);
    if (!request.page_size()) return grpc::Status::OK;

    auto first = _observed_pgs.begin();
    if (!request.cursor().empty()) {
        if (request.observation_generation() != _observation_generation)
            return {grpc::StatusCode::ABORTED, "PG observations changed"};
        const auto& cursor = request.cursor();
        const auto separator = cursor.find('/');
        std::pair<uint64_t, uint64_t> key{};
        if (separator == std::string::npos)
            return {grpc::StatusCode::INVALID_ARGUMENT, "invalid PG cursor"};
        const auto middle = cursor.data() + separator;
        const auto end = cursor.data() + cursor.size();
        const auto pool = std::from_chars(cursor.data(), middle, key.first);
        const auto pg = std::from_chars(middle + 1, end, key.second);
        if (pool.ec != std::errc{} || pool.ptr != middle || pg.ec != std::errc{} || pg.ptr != end)
            return {grpc::StatusCode::INVALID_ARGUMENT, "invalid PG cursor"};
        first = _observed_pgs.upper_bound(key);
    }
    const auto count = std::min(request.page_size(), uint32_t{64});
    for (uint32_t i = 0; first != _observed_pgs.end() && i < count; ++i) {
        const auto& observed = first->second;
        auto& pg = *reply.add_pgs();
        pg.set_pool_id(first->first.first);
        pg.set_pg_id(first->first.second);
        pg.set_leader_id(-1);
        pg.set_applied_revision(-1);
        if (const auto& local = observed.local) {
            pg.set_shard_id(local->shard);
            pg.set_applied_revision(local->version);
            pg.set_mode(local->immutable ? msg::IMMUTABLE : msg::MUTABLE);
            pg.set_state(local->active ? msg::OSD_PG_ACTIVE : msg::OSD_PG_RECOVERED);
            if (local->immutable) for (const auto id : local->osds) pg.add_members(id);
        }
        if (const auto& leader = observed.leader) {
            pg.set_shard_id(leader->shard);
            pg.set_term(leader->term);
            pg.set_leader_id(leader->leader_id);
            for (const auto id : leader->members) pg.add_members(id);
        }
        if (const auto& proof = observed.membership) {
            pg.set_shard_id(proof->committed.shard);
            pg.set_committed_membership_index(proof->committed.committed_index);
            for (const auto id : proof->committed.members) pg.add_committed_members(id);
        }
        if (observed.deleting) pg.set_state(msg::OSD_PG_DELETING);
        if (const auto shard = observed.frozen_shard) {
            pg.set_shard_id(*shard);
            pg.set_state(msg::OSD_PG_FROZEN);
            pg.set_mode(msg::IMMUTABLE);
        }
        if (++first != _observed_pgs.end() && i + 1 == count)
            reply.set_next_cursor(std::to_string(pg.pool_id()) + "/" + std::to_string(pg.pg_id()));
    }
    return grpc::Status::OK;
}

namespace {
int sync_management_fence(const std::string& path, const std::string& record) {
    const auto directory = path.substr(0, path.rfind('/'));
    const int dir = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dir < 0) return -errno;

    auto temporary = path + ".XXXXXX";
    const int file = ::mkostemp(temporary.data(), O_CLOEXEC);
    if (file < 0) {
        const int rc = -errno;
        ::close(dir);
        return rc;
    }

    int rc = 0;
    size_t offset = 0;
    while (offset < record.size()) {
        const auto written = ::write(file, record.data() + offset, record.size() - offset);
        if (written < 0 && errno == EINTR) continue;
        if (written <= 0) {
            rc = written < 0 ? -errno : -EIO;
            break;
        }
        offset += written;
    }
    if (!rc && ::fsync(file) < 0) rc = -errno;
    if (::close(file) < 0 && !rc) rc = -errno;
    if (!rc && ::rename(temporary.c_str(), path.c_str()) < 0) rc = -errno;
    if (!rc && ::fsync(dir) < 0) rc = -errno;
    if (rc) ::unlink(temporary.c_str());
    ::close(dir);
    return rc;
}
}

grpc::Status controlplane::accept_management_fence(const msg::OSDControlFence& fence, int id) {
    if (fence.osd_uuid() != _inventory.uuid() || fence.startup_id() != _inventory.startup_id())
        return {grpc::StatusCode::FAILED_PRECONDITION, "OSD identity or startup ID mismatch"};
    if (id < 0 || !fence.leader_revision())
        return {grpc::StatusCode::INVALID_ARGUMENT, "invalid OSD ID or leader revision"};
    if (_management_fence_path.empty())
        return {grpc::StatusCode::FAILED_PRECONDITION, "durable management fence is unavailable"};

    if (!_management_leader_revision) {
        const int file = ::open(_management_fence_path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
        if (file >= 0) {
            msg::InitializeOSDRequest persisted;
            char data[256];
            ssize_t n;
            do { n = ::read(file, data, sizeof(data)); } while (n < 0 && errno == EINTR);
            if (n <= 0 || n == sizeof(data) || !persisted.ParseFromArray(data, n) ||
                persisted.fence().osd_uuid() != _inventory.uuid() ||
                !persisted.fence().leader_revision() || persisted.osd_id() < 0)
                return {grpc::StatusCode::DATA_LOSS, "invalid durable management fence"};
            _management_leader_revision = persisted.fence().leader_revision();
            _management_osd_id = persisted.osd_id();
        } else if (errno != ENOENT) {
            return {grpc::StatusCode::UNAVAILABLE, "cannot read durable management fence"};
        }
    }

    if (fence.leader_revision() < _management_leader_revision ||
        (_management_osd_id >= 0 && id != _management_osd_id))
        return {grpc::StatusCode::FAILED_PRECONDITION, "stale leader or conflicting OSD ID"};
    if (fence.leader_revision() == _management_leader_revision && !_management_fence_uncertain)
        return grpc::Status::OK;

    msg::InitializeOSDRequest record;
    record.mutable_fence()->set_osd_uuid(fence.osd_uuid());
    record.mutable_fence()->set_leader_revision(fence.leader_revision());
    record.set_osd_id(id);
    if (const auto rc = sync_management_fence(_management_fence_path, record.SerializeAsString())) {
        SPDK_ERRLOG("cannot persist management fence: %d\n", rc);
        // Rename may have succeeded before directory fsync failed. Force a new
        // read and durable write before accepting any further mutation.
        _management_leader_revision = 0;
        _management_osd_id = -1;
        _management_fence_uncertain = true;
        return {grpc::StatusCode::UNAVAILABLE, "cannot persist management fence"};
    }
    _management_leader_revision = fence.leader_revision();
    _management_osd_id = id;
    _management_fence_uncertain = false;
    return grpc::Status::OK;
}

grpc::Status controlplane::initialize_management(const msg::InitializeOSDRequest& request, msg::OSDControlAck& reply) {
    if (_quiescing)
        return {grpc::StatusCode::FAILED_PRECONDITION, "Monitor-driven initialization is unavailable"};
    if (!request.has_config() || request.config().revision() < 0)
        return {grpc::StatusCode::INVALID_ARGUMENT, "missing or invalid bootstrap configuration"};
    const auto result = accept_management_fence(request.fence(), request.osd_id());
    if (!result.ok()) return result;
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

grpc::Status controlplane::apply_management(const msg::OSDDesiredState& request, msg::OSDControlAck& reply) {
    if (!_booted || _quiescing)
        return {grpc::StatusCode::FAILED_PRECONDITION, "OSD is not accepting desired state"};
    if (request.revision() <= 0 || !request.has_config() || !request.has_osd_map() ||
        !request.has_pg_map() || request.config().revision() > request.revision())
        return {grpc::StatusCode::INVALID_ARGUMENT, "incomplete desired state"};
    const auto result = accept_management_fence(request.fence(), _id);
    if (!result.ok()) return result;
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

bool controlplane::start_management(const std::string& address, msg::OSDInfoReply inventory,
                                    std::string fence_path, apply_config_callback apply,
                                    std::function<void(int)> start) {
    if (_management_server) return false;
    grpc::ServerBuilder builder;
    builder.AddListeningPort(address, grpc::InsecureServerCredentials());
    builder.RegisterService(static_cast<msg::OSDControlService::AsyncService*>(this));
    _management_queue = builder.AddCompletionQueue();
    _management_server = builder.BuildAndStart();
    if (!_management_server) {
        _management_queue->Shutdown();
        _management_queue.reset();
        return false;
    }
    _inventory = std::move(inventory);
    _management_fence_path = std::move(fence_path);
    _apply_config = std::move(apply);
    _start_assigned_osd = std::move(start);
    _owner_poller.register_poller([](void* arg) {
        return static_cast<controlplane*>(arg)->poll();
    }, this, 1000, "controlplane_owner_poller");
    for (uint32_t shard = 0; shard < _inventory.shard_count(); ++shard)
        _management_shards.push_back(std::make_shared<shard_observation>());
    arm_management_calls();
    _management_poller.register_poller([](void* arg) {
        return static_cast<controlplane*>(arg)->poll_management();
    }, this, 1000, "monitor_management_rpc_poller");
    return true;
}

void controlplane::probe_management_shards() {
    const auto now = std::chrono::steady_clock::now();
    if (now < _next_management_probe) return;
    _next_management_probe = now + std::chrono::seconds(1);

    auto& runtime = core_sharded::get_core_sharded();
    for (uint32_t shard = 0; shard < _management_shards.size(); ++shard) {
        auto observation = _management_shards[shard];
        if (observation->outstanding.exchange(true, std::memory_order_acq_rel)) continue;
        const auto rc = runtime.invoke_on(shard, [observation] {
            const std::lock_guard lock(observation->sample_mutex);
            ++observation->progress;
            observation->last_progress_ms = management_clock_ms();
            observation->client_io = observability::shard_client_io;
            observation->outstanding.store(false, std::memory_order_release);
        });
        if (rc) observation->outstanding.store(false, std::memory_order_release);
    }
}

int controlplane::poll_management() {
    probe_management_shards();
    const auto no_wait = gpr_inf_past(GPR_CLOCK_MONOTONIC);
    int count = 0;
    for (; count < 32; ++count) {
        void* tag{};
        bool ok{};
        if (_management_queue->AsyncNext(&tag, &ok, no_wait) != grpc::CompletionQueue::GOT_EVENT)
            break;
        static_cast<management_call*>(tag)->proceed(ok);
    }
    return count ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;
}

void controlplane::stop_management() {
    if (!_management_server) return;
    _management_poller.unregister_poller();
    _management_server->Shutdown(std::chrono::system_clock::now());
    _management_queue->Shutdown();
    void* tag{};
    bool ok{};
    while (_management_queue->Next(&tag, &ok)) delete static_cast<management_call*>(tag);
    _management_server.reset();
    _management_queue.reset();
    _management_shards.clear();
}
