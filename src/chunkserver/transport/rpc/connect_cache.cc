// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "transport/rpc/connect_cache.h"
#include "runtime/spdk_executor.h"

connect_cache::connect_cache(core_sharded& shards, boost::property_tree::ptree& conf)
  : _mutex(PTHREAD_MUTEX_INITIALIZER)
  , _transport_mode(parse_transport_mode(conf))
  , _runtime(shards)
  , _shard_count(shards.count()) {
    _rdma_transports.resize(_shard_count);
    _tcp_transports.resize(_shard_count);
    _cache.resize(_shard_count);

    if (_transport_mode == transport_mode::rdma) {
        auto opts = msg::rdma::client::make_options(conf);
        for (uint32_t shard = 0; shard < _shard_count; ++shard) {
            auto* thread = shards.thread_for_shard(shard);
            const auto socket = spdk_env_get_socket_id(shards.shard_cores()[shard]);
            auto client = std::make_shared<msg::rdma::client>(
                "connect_cache" + std::to_string(shard), thread, opts, socket);
            _rdma_transports[shard] = std::move(client);
        }
        for (const auto& client : _rdma_transports) client->start();
    } else {
        auto opts = msg::tcp::client::make_options(conf);
        for (uint32_t shard = 0; shard < _shard_count; ++shard) {
            msg::tcp::execution executor{
                runtime::spdk_executor{shards.thread_for_shard(shard)}, runtime::prepare_blocking_worker
            };
            auto client = std::make_shared<msg::tcp::client>(
                "connect_cache" + std::to_string(shard), opts, std::move(executor));
            client->start();
            _tcp_transports[shard] = std::move(client);
        }
    }
}
