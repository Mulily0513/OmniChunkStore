// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "transport/rpc/connect_cache.h"

connect_cache::connect_cache(
  core_sharded& shards, boost::property_tree::ptree& settings,
  const std::vector<std::shared_ptr<runtime::memory::dma_buffer_pool>>& payload_pools)
  : _runtime(shards)
  , _shard_count(shards.count())
  , _cache(_shard_count)
  , _pending(_shard_count) {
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

    auto& pending = _pending[shard];
    auto current = _cache[shard].find(node);
    if (current != _cache[shard].end() && current->second.address == address &&
        current->second.port == port && !current->second.channel->is_terminated()) {
        pending.erase(node);
        auto channel = current->second.channel;
        done(true, channel.get());
        return;
    }

    auto existing = pending.find(node);
    if (existing != pending.end() && existing->second->address == address && existing->second->port == port) {
        existing->second->listeners.push_back(std::move(done));
        return;
    }

    if (current != _cache[shard].end()) observability::observe_transport_event(transport_name(), "reconnect");
    auto attempt = std::make_shared<pending_connection>(address, port, std::vector<connect_listener>{});
    attempt->listeners.push_back(std::move(done));
    pending[node] = attempt;
    emplace_connection(shard, std::move(address), port,
      [this, shard, node, attempt](bool ok, connect_ptr channel) {
          auto& pending = _pending[shard];
          auto current = pending.find(node);
          const bool active = current != pending.end() && current->second == attempt;
          if (active) pending.erase(current);
          const bool installed = active && ok && channel && !channel->is_terminated();
          if (installed) {
              auto& cached = _cache[shard][node];
              auto previous = std::move(cached.channel);
              cached = {channel, attempt->address, attempt->port};
              if (previous && previous != channel)
                  _clients[shard]->remove_connection(std::move(previous), [](bool) {});
          } else if (channel) {
              _clients[shard]->remove_connection(std::move(channel), [](bool) {});
          }
          for (auto& callback : attempt->listeners) {
              const bool usable = installed && !channel->is_terminated();
              callback(usable, usable ? channel.get() : nullptr);
          }
      });
}

connect_cache::connect_ptr connect_cache::get_connect(uint32_t shard, int node) {
    if (shard < _shard_count) {
        auto current = _cache[shard].find(node);
        if (current != _cache[shard].end()) {
            auto channel = current->second.channel;
            if (!channel->is_terminated()) {
                observability::observe_transport_pool_lookup(transport_name(), true);
                return channel;
            }
            if (!_pending[shard].contains(node))
                create_connect(shard, node, current->second.address, current->second.port,
                               [](bool, msg::rpc_connection*) {});
        }
    }
    observability::observe_transport_pool_lookup(transport_name(), false);
    return nullptr;
}

void connect_cache::emplace_connection(uint32_t shard, std::string address, uint16_t port,
                                        msg::rpc_client::connection_callback callback) {
    const auto started = std::chrono::steady_clock::now();
    _clients[shard]->emplace_connection(std::move(address), port,
      [this, started, callback = std::move(callback)](bool ok, connect_ptr channel) {
          const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - started).count();
          observability::observe_transport_connect(transport_name(), static_cast<uint64_t>(elapsed), ok);
          callback(ok, std::move(channel));
      });
}

void connect_cache::update_endpoint(uint32_t shard, int key, std::string address, uint16_t port,
                                    std::function<void(bool)> done) {
    if (shard >= _shard_count) {
        done(false);
        return;
    }
    const auto rc = _runtime.invoke_on(shard, [this, shard, key, address = std::move(address), port, done] {
        create_connect(shard, key, address, port, [done](bool ok, msg::rpc_connection*) { done(ok); });
    });
    if (rc) done(false);
}

void connect_cache::forget_endpoint(int key) {
    for (uint32_t shard = 0; shard < _shard_count; ++shard) {
        const auto rc = _runtime.invoke_on(shard, [this, shard, key] {
            remove_connect(shard, key, [](bool) {});
        });
        if (rc) SPDK_ERRLOG("Cannot remove endpoint %d on shard %u: %d\n", key, shard, rc);
    }
}
