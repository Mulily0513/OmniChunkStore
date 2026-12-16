// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "runtime/config/config.h"
#include "transport/rpc/connect_cache.h"

#include <algorithm>

connect_cache::connect_cache(
  core_sharded& shards, boost::property_tree::ptree& settings,
  const std::vector<std::shared_ptr<runtime::memory::dma_buffer_pool>>& payload_pools)
  : _runtime(shards)
  , _shard_count(shards.count())
  , _cache(_shard_count)
  , _pending(_shard_count)
  , _advertised(_shard_count)
  , _backend_dials(_shard_count)
  , _inflight_dials(_shard_count)
  , _stopping(_shard_count) {
    _clients.reserve(_shard_count);
    for (uint32_t shard = 0; shard < _shard_count; ++shard) {
        _clients.push_back(std::make_unique<msg::rpc_client>(
          "connect_cache" + std::to_string(shard), shards.thread_for_shard(shard), settings,
          spdk_env_get_socket_id(shards.shard_cores()[shard]),
          shard < payload_pools.size() ? payload_pools[shard] : nullptr));
    }
    for (auto& client : _clients) client->start();
}

void connect_cache::create_connect(int32_t shard, int node, std::string address, uint16_t port,
                                   connect_listener done) {
    if (shard < 0 || static_cast<uint32_t>(shard) >= _shard_count) {
        done(false, nullptr);
        return;
    }
    const remote_shard peer{node, static_cast<uint32_t>(shard)};
    if (const auto known = _advertised[shard].find(peer); known != _advertised[shard].end()) {
        create_connect(static_cast<uint32_t>(shard), peer, known->second, std::move(done));
        return;
    }
    create_connect(static_cast<uint32_t>(shard), peer,
                   {{_clients[shard]->legacy_transport(), std::move(address), port}}, std::move(done));
}

void connect_cache::create_connect(uint32_t shard, connection_key node, std::vector<msg::endpoint> endpoints,
                                   connect_listener done) {
    if (_stopping[shard]) {
        done(false, nullptr);
        return;
    }
    auto& pending = _pending[shard];
    auto& cache = _cache[shard];
    auto current = cache.find(node);
    if (current != cache.end() && !current->second.channel->is_terminated() &&
        std::find(endpoints.begin(), endpoints.end(), current->second.selected) != endpoints.end()) {
        current->second.endpoints = std::move(endpoints);
        auto channel = current->second.channel;
        done(true, channel.get());
        return;
    }

    auto existing = pending.find(node);
    if (existing != pending.end() && existing->second->endpoints == endpoints) {
        auto& waiters = existing->second->listeners;
        if (waiters.size() == max_waiters_per_route) done(false, nullptr);
        else waiters.push_back(std::move(done));
        return;
    }

    if (existing == pending.end() && current == cache.end() &&
        cache.size() + pending.size() >= max_routes_per_shard) {
        done(false, nullptr);
        return;
    }
    connect_ptr previous;
    if (current != cache.end()) {
        observability::observe_transport_event(transport_name(current->second.selected.transport), "reconnect");
        previous = current->second.channel;
        unpublish_channel(shard, node.peer, previous);
    }
    auto attempt = std::make_shared<pending_connection>(std::move(endpoints), std::vector<connect_listener>{});
    attempt->listeners.push_back(std::move(done));
    pending[node] = attempt;
    if (previous) _clients[shard]->remove_connection(std::move(previous), [](bool) {});
    const auto active = pending.find(node);
    if (active == pending.end() || active->second != attempt) {
        for (auto& callback : attempt->listeners) callback(false, nullptr);
        return;
    }
    dial(shard, node, std::move(attempt), 0);
}

void connect_cache::unpublish_channel(uint32_t shard, remote_shard peer, const connect_ptr& channel) {
    auto& cache = _cache[shard];
    for (const connection_key key : {connection_key{peer}, connection_key{peer, msg::transport_type::tcp},
                                     connection_key{peer, msg::transport_type::rdma}}) {
        const auto entry = cache.find(key);
        if (entry != cache.end() && entry->second.channel == channel) cache.erase(entry);
    }
}

connect_cache::connect_ptr connect_cache::find_channel(uint32_t shard, remote_shard peer,
                                                        const msg::endpoint& endpoint) {
    auto& cache = _cache[shard];
    for (const connection_key key : {connection_key{peer}, connection_key{peer, endpoint.transport}}) {
        const auto entry = cache.find(key);
        if (entry != cache.end() && entry->second.selected == endpoint &&
            !entry->second.channel->is_terminated()) return entry->second.channel;
    }
    return {};
}

void connect_cache::dial(uint32_t shard, connection_key node, std::shared_ptr<pending_connection> attempt, size_t index) {
    auto& client = *_clients[shard];
    while (index < attempt->endpoints.size() && !client.supports(attempt->endpoints[index].transport)) ++index;
    if (index < attempt->endpoints.size()) {
        if (auto reused = find_channel(shard, node.peer, attempt->endpoints[index])) {
            finish_dial(shard, node, attempt, index, true, std::move(reused), false);
            return;
        }
    }
    const auto reject = [&] {
        _pending[shard].erase(node);
        for (auto& callback : attempt->listeners) callback(false, nullptr);
    };
    if (index == attempt->endpoints.size()) return reject();
    auto endpoint = attempt->endpoints[index];
    dial_key key{node.peer, endpoint.transport, endpoint.address, endpoint.port};
    auto& dials = _backend_dials[shard];
    if (auto existing = dials.find(key); existing != dials.end()) {
        if (existing->second.size() >= max_waiters_per_route) return reject();
        existing->second.push_back({node, std::move(attempt), index});
        return;
    }
    if (_inflight_dials[shard] >= max_routes_per_shard) return reject();
    dials.emplace(key, std::vector<dial_waiter>{{node, std::move(attempt), index}});
    const auto started = std::chrono::steady_clock::now();
    const auto* transport = transport_name(endpoint.transport);
    ++_inflight_dials[shard];
    client.emplace_connection(std::move(endpoint),
      [this, shard, key = std::move(key), transport, started](bool ok, connect_ptr channel) {
          const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - started).count();
          observability::observe_transport_connect(transport, static_cast<uint64_t>(elapsed), ok);
          finish_backend_dial(shard, key, ok, std::move(channel));
      });
}

void connect_cache::finish_backend_dial(uint32_t shard, const dial_key& key, bool ok, connect_ptr channel) {
    --_inflight_dials[shard];
    auto dial = _backend_dials[shard].extract(key);
    bool published = false;
    for (const auto& waiter : dial.mapped()) {
        const auto current = _pending[shard].find(waiter.route);
        const bool active = current != _pending[shard].end() && current->second == waiter.attempt;
        const auto& endpoint = waiter.attempt->endpoints[waiter.index];
        const bool usable = active && ok && channel && !channel->is_terminated() &&
          (!published || find_channel(shard, waiter.route.peer, endpoint) == channel);
        published |= usable;
        finish_dial(shard, waiter.route, waiter.attempt, waiter.index, usable,
                    usable ? channel : nullptr, false);
    }
    if (!published && channel) _clients[shard]->remove_connection(std::move(channel), [](bool) {});
}

void connect_cache::finish_dial(uint32_t shard, connection_key node, const std::shared_ptr<pending_connection>& attempt,
                                size_t index, bool ok, connect_ptr channel, bool backend_dial) {
    if (backend_dial) --_inflight_dials[shard];
    auto& pending = _pending[shard];
    auto current = pending.find(node);
    bool active = current != pending.end() && current->second == attempt;
    const bool installed = active && ok && channel && !channel->is_terminated();
    auto& cache = _cache[shard];
    if (installed) {
        cache[node] = {channel, attempt->endpoints[index], attempt->endpoints};
    } else if (channel) {
        _clients[shard]->remove_connection(std::move(channel), [](bool) {});
        current = pending.find(node);
        active = current != pending.end() && current->second == attempt;
    }
    if (active && !installed && index + 1 < attempt->endpoints.size()) {
        dial(shard, node, attempt, index + 1);
        return;
    }
    if (active) pending.erase(current);
    for (auto& callback : attempt->listeners) {
        const auto published = cache.find(node);
        const bool usable = installed && published != cache.end() &&
          published->second.channel == channel && !channel->is_terminated();
        callback(usable, usable ? channel.get() : nullptr);
    }
}

connect_cache::connect_ptr connect_cache::get_connect(uint32_t shard, int node) {
    return get_connect(shard, remote_shard{node, shard});
}

connect_cache::connect_ptr connect_cache::get_connect(uint32_t shard, connection_key node) {
    if (shard < _shard_count) {
        auto current = _cache[shard].find(node);
        if (current != _cache[shard].end()) {
            auto channel = current->second.channel;
            if (!channel->is_terminated()) {
                observability::observe_transport_pool_lookup(transport_name(current->second.selected.transport), true);
                return channel;
            }
            if (!_pending[shard].contains(node))
                create_connect(shard, node, current->second.endpoints,
                               [](bool, msg::rpc_connection*) {});
        } else if (!_pending[shard].contains(node)) {
            const auto known = _advertised[shard].find(node.peer);
            if (known != _advertised[shard].end()) {
                auto candidates = known->second;
                if (node.transport) {
                    std::erase_if(candidates, [&](const auto& endpoint) {
                        return endpoint.transport != *node.transport;
                    });
                }
                if (!candidates.empty())
                    create_connect(shard, node, std::move(candidates), [](bool, msg::rpc_connection*) {});
            }
        }
    }
    observability::observe_transport_pool_lookup("unselected", false);
    return nullptr;
}

void connect_cache::update_endpoint(uint32_t shard, int key, std::string address, uint16_t port,
                                    std::function<void(bool)> done) {
    if (shard >= _shard_count) return done(false);
    update_endpoint(shard, key, {{_clients[shard]->legacy_transport(), std::move(address), port}}, std::move(done));
}

void connect_cache::update_endpoint(uint32_t shard, int key, std::vector<msg::endpoint> endpoints,
                                     std::function<void(bool)> done) {
    update_endpoint(shard, remote_shard{key, shard}, std::move(endpoints), std::move(done));
}

void connect_cache::update_endpoint(uint32_t shard, remote_shard key, std::vector<msg::endpoint> endpoints,
                                    std::function<void(bool)> done) {
    if (shard >= _shard_count) {
        done(false);
        return;
    }
    std::vector<msg::endpoint> candidates;
    const auto& client = *_clients[shard];
    for (auto transport : {msg::transport_type::rdma, msg::transport_type::tcp}) {
        if (!client.supports(transport)) continue;
        for (auto& endpoint : endpoints) {
            if (endpoint.transport == transport && !endpoint.address.empty() && endpoint.port) {
                candidates.push_back(std::move(endpoint));
                break;
            }
        }
    }
    const auto rc = _runtime.invoke_on(shard, [this, shard, key, candidates = std::move(candidates), done]() mutable {
        auto& advertised = _advertised[shard];
        if (_stopping[shard] || (!advertised.contains(key) && advertised.size() >= max_routes_per_shard)) {
            done(false);
            return;
        }
        advertised[key] = candidates;
        for (auto transport : {msg::transport_type::tcp, msg::transport_type::rdma}) {
            const connection_key pinned{key, transport};
            const auto current = _cache[shard].find(pinned);
            const auto pending = _pending[shard].find(pinned);
            const auto endpoint = std::find_if(candidates.begin(), candidates.end(), [transport](const auto& candidate) {
                return candidate.transport == transport;
            });
            if ((current != _cache[shard].end() &&
                 (endpoint == candidates.end() || *endpoint != current->second.selected)) ||
                (pending != _pending[shard].end() &&
                 (endpoint == candidates.end() || *endpoint != pending->second->endpoints.front()))) {
                remove_connect(shard, pinned, [](bool) {});
            }
        }
        create_connect(shard, key, std::move(candidates), [done](bool ok, msg::rpc_connection*) { done(ok); });
    });
    if (rc) done(false);
}

void connect_cache::forget_endpoint(int key) {
    for (uint32_t shard = 0; shard < _shard_count; ++shard) {
        const auto rc = _runtime.invoke_on(shard, [this, shard, key] {
            std::vector<remote_shard> peers{{key, shard}};
            for (const auto& entry : _advertised[shard]) {
                if (entry.first.osd == key && entry.first.shard != shard) peers.push_back(entry.first);
            }
            for (auto peer : peers) {
                _advertised[shard].erase(peer);
                for (auto transport : {msg::transport_type::tcp, msg::transport_type::rdma})
                    remove_connect(shard, connection_key{peer, transport}, [](bool) {});
                remove_connect(shard, peer, [](bool) {});
            }
        });
        if (rc) SPDK_ERRLOG("Cannot remove OSD %d on shard %u: %d\n", key, shard, rc);
    }
}

void connect_cache::forget_endpoint(uint32_t shard, int key) {
    forget_endpoint(shard, remote_shard{key, shard});
}

void connect_cache::forget_endpoint(uint32_t shard, remote_shard key) {
    if (shard >= _shard_count) return;
    const auto rc = _runtime.invoke_on(shard, [this, shard, key] {
        _advertised[shard].erase(key);
        for (auto transport : {msg::transport_type::tcp, msg::transport_type::rdma})
            remove_connect(shard, connection_key{key, transport}, [](bool) {});
        remove_connect(shard, key, [](bool) {});
    });
    if (rc) SPDK_ERRLOG("Cannot remove endpoint %d/%u on shard %u: %d\n", key.osd, key.shard, shard, rc);
}

std::optional<uint64_t> connect_cache::validate_max_in_flight_config(const std::string& value) {
    return chunkserver::config::validate_unsigned("osd", max_in_flight_config_key, value);
}
