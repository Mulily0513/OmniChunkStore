// SPDX-License-Identifier: MulanPSL-2.0
#include "service/controlplane/controlplane.h"
#include "transport/rpc/connect_cache.h"

#include "pg/manager.h"
#include "error.h"

#include <algorithm>
#include <boost/property_tree/ptree.hpp>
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

controlplane::controlplane(const std::vector<endpoint>& endpoints, size_t max_fail, bool auto_reconnect,
                           std::chrono::system_clock::duration log_period)
    : _client(std::make_shared<monitor::monitor_client>(endpoints, max_fail, auto_reconnect, log_period)) {}

std::vector<controlplane::endpoint> controlplane::monitor_endpoints(
    const boost::property_tree::ptree& settings) {
    std::vector<endpoint> endpoints;
    if (const auto hosts = settings.get_child_optional("mon_host")) {
        for (const auto& host : *hosts) {
            endpoints.emplace_back(host.second.get_value<std::string>(), monitor::default_port);
        }
    }
    return endpoints;
}

void controlplane::register_osd(const std::string& uuid, std::function<void(int, int)> done) {
    _client->start();
    const auto cluster_map_poller = [](void* arg) { return static_cast<controlplane*>(arg)->poll(); };
    _cluster_map_poller.register_poller(cluster_map_poller, this, 1000, "cluster_map_poller");
    if (uuid.empty()) {
        done(-EINVAL, -1);
        return;
    }
    msg::Request req;
    req.mutable_apply_id_request()->set_uuid(uuid);
    _client->submit(std::move(req), [this, uuid, done = std::move(done)](int rc, const msg::Response* response) {
        if (rc) return done(rc, -1);
        if (!response || !response->has_apply_id_response()) return done(-EBADMSG, -1);
        const auto& identity = response->apply_id_response();
        if (identity.errorcode() != msg::ApplyIdOk || identity.id() < 0 || identity.uuid() != uuid) {
            return done(-EINVAL, -1);
        }
        _id = identity.id();
        done(0, _id);
    }, monitor::monitor_client::retry::idempotent); // The Monitor uses the durable UUID as the idempotency key.
}

void controlplane::load_config(std::function<int(const msg::ConfigResponse&, std::map<std::string, std::string>&)> apply,
                               std::function<void(int)> done) {
    _apply_config = std::move(apply);
    refresh_config(std::move(done));
}

void controlplane::refresh_config(std::function<void(int)> done) {
    if (!_apply_config || _config_requested || _quiescing) return;
    _config_requested = true;
    msg::Request request;
    auto* config = request.mutable_config_request();
    config->set_operation(msg::ConfigRequest::SNAPSHOT);
    config->set_instance("osd." + std::to_string(_id));
    _client->submit(std::move(request),
      [this, done = std::move(done)](int rc, const msg::Response* response) {
          _config_requested = false;
          if (_quiescing) return;
          if (!rc && (!response || !response->has_config_response())) rc = -EBADMSG;
          if (!rc) {
              const auto& snapshot = response->config_response();
              const chunkserver::config::snapshot_state::values desired{
                snapshot.values().begin(), snapshot.values().end()};
              rc = _config_state.receive(snapshot.revision(), desired,
                [this, &snapshot](auto& effective) { return _apply_config(snapshot, effective); });
              if (rc != -ESTALE) report_config(rc);
          }
          if (done) done(rc);
          else if (rc) SPDK_WARNLOG("configuration refresh failed: %d\n", rc);
      });
}

void controlplane::report_config(int rc) {
    msg::Request request;
    auto* config = request.mutable_config_request();
    config->set_operation(msg::ConfigRequest::REPORT);
    auto* status = config->mutable_report();
    status->set_instance("osd." + std::to_string(_id));
    status->set_received_revision(_config_state.received());
    status->set_applied_revision(_config_state.applied());
    const auto& effective = _config_state.effective();
    status->mutable_effective()->insert(effective.begin(), effective.end());
    for (const auto& key : _config_state.pending()) status->add_restart_required(key);
    if (rc) status->set_error("configuration application failed: " + std::to_string(rc));
    _client->submit(std::move(request), [](int rc, const msg::Response*) {
        if (rc) SPDK_WARNLOG("configuration report failed: %d\n", rc);
    });
}

void controlplane::load_pgs() {
    std::map<uint64_t, std::vector<pg::pg_info_type>> recovered;
    _pm->load_pgs_map(recovered);
    for (auto& [pool, entries] : recovered) {
        auto& state = _pools[pool];
        for (auto& entry : entries) state.local.emplace(entry.pg_id, std::move(entry));
    }
}

void controlplane::report_boot(int id, const std::string& address,
                              const std::map<uint32_t, pg::core_shard_map>& ports,
                              const std::string& uuid, const std::string& config,
                              const std::string& host, std::function<void(int)> done) {
    msg::Request req;
    auto* boot = req.mutable_boot_request();
    boot->set_osd_id(id);
    boot->set_uuid(uuid);
    boot->set_address(address);
    boot->set_config(config);
    boot->set_size(1024 * 1024);
    boot->set_core_num(ports.size());
    for (const auto& [shard, endpoint] : ports) {
        auto& published = (*boot->mutable_sharded_ports())[shard];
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
    char hostname[256]{};
    if (host.empty() && ::gethostname(hostname, sizeof(hostname) - 1) != 0) return done(-errno);
    boot->set_host(host.empty() ? hostname : host);
    _client->submit(std::move(req), [this, done = std::move(done)](int rc, const msg::Response* response) {
        if (rc) return done(rc);
        if (!response || !response->has_boot_response()) return done(-EBADMSG);
        const auto result = response->boot_response().result();
        _booted = result == 0;
        if (_booted) SPDK_NOTICELOG("osd %d is booted\n", _id);
        done(result);
    }, monitor::monitor_client::retry::idempotent); // Boot retries the same UUID and endpoint.
}

void controlplane::send_data_statistics_request(std::map<std::string, observability::cluster_io>& stats) {
    if (_quiescing) return;
    msg::Request req;
    auto& data = *req.mutable_data_statistics_request()->mutable_data();
    for (const auto& [name, io] : stats) {
        auto& entry = data[name];
        entry.set_read_ios(io.read_ios);
        entry.set_read_bytes(io.read_bytes);
        entry.set_write_ios(io.write_ios);
        entry.set_write_bytes(io.write_bytes);
        entry.set_objects(io.objects);
    }
    _client->submit(std::move(req), {});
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
        _cluster_map_poller.unregister_poller();
        _client->stop(std::move(_on_stop));
        return SPDK_POLLER_BUSY;
    }

    const auto now = std::chrono::steady_clock::now();
    if (!_booted || _quiescing || _map_requested || now < _next_poll) return SPDK_POLLER_IDLE;
    _next_poll = now + std::chrono::seconds(3);
    refresh_config();
    _map_requested = true;
    msg::Request req;
    auto* map = req.mutable_get_cluster_map_request();
    map->mutable_gom_request()->set_currentversion(-1);
    map->mutable_gom_request()->set_osdid(_id);
    for (const auto& [id, pool] : _pools) {
        (*map->mutable_gpm_request()->mutable_pool_versions())[id] = pool.applied;
    }

    _client->submit(std::move(req), [this](int rc, const msg::Response* response) {
        _map_requested = false;
        if (rc || _quiescing || !response || !response->has_get_cluster_map_response()) return;
        const auto& result = response->get_cluster_map_response();
        if (!result.has_gom_response() || !process_osd_map(result.gom_response())) return;
        process_pg_map(result.gpm_response());
    });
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
    _pm->delete_partition(pool, pg,
      [this, pool, pg](void*, int rc) {
        post([this, pool, pg, rc] {
            if (!rc) _pools.at(pool).local.erase(pg);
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
        for (const auto& [pg, _] : state.local) remove.push_back(pg);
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
    auto& local = _pools.at(pool).local;
    const uint64_t pg = info.pgid();
    const auto found = local.find(pg);
    const bool exists = found != local.end();
    const bool remapped = (info.state() & pg_remapped) != 0;
    const bool immutable = info.mode() == msg::IMMUTABLE;
    if (immutable && remapped) {
        _pools.at(pool).failed = true;
        return;
    }
    const bool current_member = has_member(info.osdid(), _id);
    if (!current_member && !(remapped && has_member(info.newosdid(), _id))) {
        if (exists && info.version() >= found->second.version) remove_pg(pool, pg);
        return;
    }
    if (exists && found->second.version > info.version()) return;
    if (exists && found->second.active && found->second.version == info.version()) return;

    auto current = members(info.osdid(), info.coreindex());
    if (!current) {
        _pools.at(pool).failed = true;
        return;
    }

    ++_pools.at(pool).pending;
    ++_pg_operations;
    const auto& applied_members = remapped && exists ? info.newosdid() : info.osdid();
    pg::pg_info_type target{pg, info.version(), true, {applied_members.begin(), applied_members.end()}};
    auto done = [this, pool, pg, target = std::move(target)](int rc) mutable {
        post([this, pool, pg, target = std::move(target), rc]() mutable {
            --_pg_operations;
            if (!rc) _pools.at(pool).local.insert_or_assign(pg, std::move(target));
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

    auto next = remapped ? members(info.newosdid(), info.coreindex()) :
                           std::optional<std::vector<pg::osd_info_t>>{};
    if (remapped && !next) return done(-ENODEV);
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
    if (found->second.active) return apply(0);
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

void controlplane::create_pg(uint64_t pool, uint64_t pg, int64_t revision, callback done) {
    post([this, pool, pg, revision, done = std::move(done)]() mutable {
        if (_quiescing) return done(-ESHUTDOWN);
        if (_pm->contains(pool, pg)) return done(0);
        start_pg_creation(pool, pg, 0, revision, {}, false, std::move(done));
    });
}

template<class Request, class Reply>
void controlplane::dispatch_management(const Request* request, Reply* reply, google::protobuf::Closure* done) {
    post([this, request, reply, done] {
        if (_quiescing) {
            reply->set_state(-ESHUTDOWN);
            done->Run();
            return;
        }
        _pm->process(request, reply, done);
    });
}

void controlplane::process(const osd::add_node_request* req, osd::add_node_response* rsp,
                           google::protobuf::Closure* done) { dispatch_management(req, rsp, done); }
void controlplane::process(const osd::remove_node_request* req, osd::remove_node_response* rsp,
                           google::protobuf::Closure* done) { dispatch_management(req, rsp, done); }
void controlplane::process(const osd::change_nodes_request* req, osd::change_nodes_response* rsp,
                           google::protobuf::Closure* done) { dispatch_management(req, rsp, done); }

void controlplane::notify_leader(pg_leader_elected event, callback done) {
    msg::Request req;
    auto* update = req.mutable_leader_be_elected_request();
    update->set_leaderid(event.leader_id);
    update->set_poolid(event.pool_id);
    update->set_pgid(event.pg_id);
    for (auto id : event.members) update->add_osdlist(id);
    for (auto id : event.next_members) update->add_newosdlist(id);
    _client->submit(std::move(req), [done = std::move(done)](int rc, const msg::Response* response) {
        if (!rc && (!response || !response->leader_be_elected_response().ok())) rc = -EIO;
        if (rc) SPDK_WARNLOG("Monitor did not accept leader notification: %d\n", rc);
        if (done) done(rc);
    }, monitor::monitor_client::retry::unsent);
}

void controlplane::notify_membership(pg_membership_changed event, pg_event_handlers::acknowledge ack) {
    msg::Request req;
    auto* update = req.mutable_pg_member_change_finish_request();
    update->set_result(event.result);
    update->set_poolid(event.pool_id);
    update->set_pgid(event.pg_id);
    for (auto id : event.members) update->add_osdlist(id);
    _client->submit(std::move(req), [ack = std::move(ack)](int rc, const msg::Response* response) {
        if (ack) ack(!rc && response && response->pg_member_change_finish_response().ok());
    }, monitor::monitor_client::retry::unsent);
}

std::shared_ptr<const pg_event_handlers> controlplane::events() {
    auto handlers = std::make_shared<pg_event_handlers>();
    handlers->leader_elected = [weak = weak_from_this()](pg_leader_elected event) {
        if (auto self = weak.lock()) self->notify_leader(std::move(event));
    };
    handlers->membership_changed = [weak = weak_from_this()](
        pg_membership_changed event, pg_event_handlers::acknowledge ack) {
        if (auto self = weak.lock()) self->notify_membership(std::move(event), std::move(ack));
        else if (ack) ack(false);
    };
    return handlers;
}
