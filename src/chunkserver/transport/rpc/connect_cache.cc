// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "transport/rpc/connect_cache.h"

connect_cache::connect_cache(core_sharded& shards, boost::property_tree::ptree& settings)
  : _runtime(shards)
  , _shard_count(shards.count())
  , _cache(_shard_count) {
    _clients.reserve(_shard_count);
    for (uint32_t shard = 0; shard < _shard_count; ++shard) {
        _clients.push_back(std::make_unique<msg::rpc_client>(
          "connect_cache" + std::to_string(shard), shards.thread_for_shard(shard), settings,
          spdk_env_get_socket_id(shards.shard_cores()[shard])));
    }
    for (auto& client : _clients) client->start();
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
