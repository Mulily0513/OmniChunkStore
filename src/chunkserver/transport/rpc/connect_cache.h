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
#include <tuple>

#include <boost/property_tree/ptree.hpp>

#include "transport/rpc/rpc_client.h"
#include "runtime/core_sharded.h"
#include "runtime/memory/dma_buffer_pool.h"
#include "runtime/utils.h"
#include "transport/transport_metrics.h"

class connect_cache {
public:
    static constexpr const char* max_in_flight_config_key = "msg_tcp_max_in_flight";
    static std::optional<uint64_t> validate_max_in_flight_config(const std::string& value);
    struct remote_shard {
        int osd;
        uint32_t shard;
        auto operator<=>(const remote_shard&) const = default;
    };
    struct connection_key {
        remote_shard peer;
        std::optional<msg::transport_type> transport;
        connection_key(remote_shard route, std::optional<msg::transport_type> pinned = {})
          : peer(route), transport(pinned) {}
        connection_key(int osd, uint32_t shard) : peer{osd, shard} {}
        auto operator<=>(const connection_key&) const = default;
    };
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
    void update_endpoint(uint32_t shard, int key, std::vector<msg::endpoint>, std::function<void(bool)> done);
    void update_endpoint(uint32_t shard, remote_shard peer, std::vector<msg::endpoint>, std::function<void(bool)> done);
    void forget_endpoint(int key);
    void forget_endpoint(uint32_t shard, int key);
    void forget_endpoint(uint32_t shard, remote_shard peer);

    bool contains(uint32_t shard_id, int node_id) {
        if (shard_id >= _shard_count) {
            return false;
        }
        return _cache[shard_id].contains({node_id, shard_id});
    }

    connect_ptr get_connect(uint32_t shard, int node);
    connect_ptr get_connect(uint32_t shard, connection_key peer);

    void retire_connect(uint32_t shard, remote_shard peer, const connect_ptr& expected) {
        if (shard >= _shard_count || !expected) return;
        auto& cache = _cache[shard];
        const auto current = cache.find(peer);
        if (current != cache.end() && current->second.channel == expected) {
            remove_connect(shard, peer, [](bool) {});
        }
    }

    template<typename Callback>
    void remove_connect(uint32_t shard_id, int node_id, Callback&& on_removed) {
        remove_connect(shard_id, remote_shard{node_id, shard_id}, std::forward<Callback>(on_removed));
    }

    template<typename Callback>
    void remove_connect(uint32_t shard_id, connection_key node_id, Callback&& on_removed) {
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

        auto channel = iter->second.channel;
        const auto* transport = transport_name(iter->second.selected.transport);
        unpublish_channel(shard_id, node_id.peer, channel);
        auto callback = std::forward<Callback>(on_removed);
        _clients[shard_id]->remove_connection(
          std::move(channel),
          [transport, callback = std::move(callback)](bool is_ok) mutable {
              if (is_ok) observability::observe_transport_event(transport, "close");
              callback(is_ok);
          });
    }

private:
    friend struct connect_cache_test;

    struct cached_connection {
        connect_ptr channel;
        msg::endpoint selected;
        std::vector<msg::endpoint> endpoints;
    };

    struct pending_connection {
        std::vector<msg::endpoint> endpoints;
        std::vector<connect_listener> listeners;
    };

    using dial_key = std::tuple<remote_shard, msg::transport_type, std::string, uint16_t>;
    struct dial_waiter {
        connection_key route;
        std::shared_ptr<pending_connection> attempt;
        size_t index;
    };

    void finish_backend_dial(uint32_t shard, const dial_key& key, bool ok, connect_ptr channel);

    static const char* transport_name(msg::transport_type type) noexcept {
        return type == msg::transport_type::tcp ? "tcp" : "rdma";
    }

    void create_connect(uint32_t shard, connection_key node, std::vector<msg::endpoint>, connect_listener);
    void unpublish_channel(uint32_t shard, remote_shard, const connect_ptr&);
    connect_ptr find_channel(uint32_t shard, remote_shard, const msg::endpoint&);
    void dial(uint32_t shard, connection_key node, std::shared_ptr<pending_connection>, size_t index);
    void finish_dial(uint32_t shard, connection_key node, const std::shared_ptr<pending_connection>&,
                     size_t index, bool ok, connect_ptr channel, bool backend_dial = true);
    static constexpr size_t max_routes_per_shard = 4096;
    static constexpr size_t max_waiters_per_route = 128;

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
                  _stopping[shard_id] = 1;
                  _cache[shard_id].clear();
                  _pending[shard_id].clear();
                  _advertised[shard_id].clear();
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
    std::vector<std::map<connection_key, cached_connection>> _cache;
    std::vector<std::map<connection_key, std::shared_ptr<pending_connection>>> _pending;
    std::vector<std::map<remote_shard, std::vector<msg::endpoint>>> _advertised;
    std::vector<std::map<dial_key, std::vector<dial_waiter>>> _backend_dials;
    std::vector<size_t> _inflight_dials;
    std::vector<uint8_t> _stopping;
};
