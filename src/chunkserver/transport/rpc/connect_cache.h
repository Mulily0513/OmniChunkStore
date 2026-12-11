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

#pragma once

#include <map>
#include <chrono>
#include <vector>
#include <cstdint>
#include <memory>
#include <optional>

#include <boost/property_tree/ptree.hpp>

#include "transport/rpc/rpc_client.h"
#include "runtime/core_sharded.h"
#include "runtime/memory/dma_buffer_pool.h"
#include "runtime/utils.h"
#include "observability/metrics.h"

class connect_cache {
public:
    using connect_ptr = std::shared_ptr<msg::rpc_connection>;
    using connect_listener = std::function<void(bool, msg::rpc_connection*)>;

    connect_cache(core_sharded& runtime, boost::property_tree::ptree& conf,
                  const std::vector<std::shared_ptr<runtime::memory::dma_buffer_pool>>& payload_pools = {});

    connect_cache(const connect_cache&) = delete;
    connect_cache& operator=(const connect_cache&) = delete;

    void create_connect(int32_t shard, int node, std::string address, uint16_t port, connect_listener done);

    // Submit an advertised endpoint from outside its owner shard.
    void update_endpoint(uint32_t shard, int key, std::string address, uint16_t port,
                         std::function<void(bool)> done);
    void forget_endpoint(int key);

    bool contains(uint32_t shard_id, int node_id) {
        if (shard_id >= _shard_count) {
            return false;
        }
        return _cache[shard_id].find(node_id) != _cache[shard_id].end();
    }

    connect_ptr get_connect(uint32_t shard, int node);

    template<typename Callback>
    void remove_connect(uint32_t shard_id, int node_id, Callback&& on_removed) {
        if (shard_id >= _shard_count) {
            on_removed(false);
            return;
        }
        const bool pending = _pending[shard_id].erase(node_id) != 0;
        auto iter = _cache[shard_id].find(node_id);
        if (iter == _cache[shard_id].end()) {
            on_removed(pending);
            return;
        }

        auto cached = iter->second;
        auto callback = std::forward<Callback>(on_removed);
        _clients[shard_id]->remove_connection(
          cached.channel,
          [this, node_id, shard_id, channel = cached.channel, callback = std::move(callback)](bool is_ok) mutable {
              if (!is_ok) {
                  callback(false);
                  return;
              }
              auto current = _cache[shard_id].find(node_id);
              if (current != _cache[shard_id].end() && current->second.channel == channel) {
                  _cache[shard_id].erase(current);
              }
              observability::observe_transport_event(transport_name(), "close");
              callback(true);
          });
    }

private:
    struct cached_connection {
        connect_ptr channel;
        std::string address;
        uint16_t port;
    };

    struct pending_connection {
        std::string address;
        uint16_t port;
        std::vector<connect_listener> listeners;
    };

    const char* transport_name() const noexcept { return _clients.front()->transport_name(); }

    void emplace_connection(uint32_t shard, std::string address, uint16_t port,
                            msg::rpc_client::connection_callback callback);

    struct stop_context {
        std::function<void()> cb_fn;
    };

public:
    void stop(std::optional<std::function<void()>>&& on_stop = std::nullopt) noexcept {
        auto ctx = new stop_context{};
        if (on_stop.has_value()) {
            ctx->cb_fn = on_stop.value();
        } else {
            ctx->cb_fn = []() {};
        }
        auto thread = spdk_get_thread();
        auto func = [thread, ctx](void*, int) {
            auto cur_thread = spdk_get_thread();
            if (thread != cur_thread) {
                spdk_thread_send_msg(thread, _stop_done, ctx);
            } else {
                _stop_done(ctx);
            }
        };
        auto shard_num = _shard_count;
        utils::multi_complete* complete = new utils::multi_complete(shard_num, shard_num, func, nullptr);
        for (uint32_t shard_id = 0; shard_id < shard_num; shard_id++) {
            auto rc = _runtime.invoke_on(
              shard_id,
              [this, shard_id, complete]() {
                  auto cached_conn_num = _cache[shard_id].size();
                  SPDK_NOTICELOG(
                    "Stopping connect cache shard %u, cached connections=%zu\n",
                    shard_id,
                    cached_conn_num);
                  _cache[shard_id].clear();
                  _pending[shard_id].clear();
                  _clients[shard_id]->stop([complete] { complete->complete(0); });
              });
            if (rc) complete->complete(rc);
        }
    }

private:
    static void _stop_done(void* arg) {
        auto* ctx = static_cast<stop_context*>(arg);
        if (ctx) {
            ctx->cb_fn();
            delete ctx;
        }
    }

    std::vector<std::unique_ptr<msg::rpc_client>> _clients;
    core_sharded& _runtime;
    uint32_t _shard_count;
    std::vector<std::map<int, cached_connection>> _cache;
    std::vector<std::map<int, std::shared_ptr<pending_connection>>> _pending;
};
