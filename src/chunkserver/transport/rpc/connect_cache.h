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
#include <pthread.h>
#include <type_traits>
#include <vector>
#include <cstdint>
#include <memory>
#include <optional>

#include <boost/property_tree/ptree.hpp>

#include "transport/rdma/client.h"
#include "transport/tcp/client.h"
#include "runtime/core_sharded.h"
#include "runtime/err_num.h"
#include "observability/metrics.h"

class connect_cache {
public:
    using connect_ptr = std::shared_ptr<msg::rpc_connection>;
    using transport_client_ptr = std::shared_ptr<msg::rdma::client>;

    connect_cache(
      ::spdk_cpuset* cpumask,
      std::shared_ptr<msg::rdma::client::options> opts,
      int sock_id = SPDK_ENV_SOCKET_ID_ANY)
      : _mutex(PTHREAD_MUTEX_INITIALIZER)
      , _shard_cores(core_sharded::get_shard_cores())
      , _transport_mode(transport_mode::rdma) {
        (void)cpumask;
        for (uint32_t i = 0; i < _shard_cores.size(); i++) {
            std::string cli_name = "connect_cache" + std::to_string(i);
            auto transport = std::make_shared<msg::rdma::client>(
              cli_name, core_sharded::get_thread(i), opts, sock_id);
            _rdma_transports.push_back(transport);
            _tcp_transports.push_back(nullptr);
            transport->start();
            _cache.emplace_back();
        }
    }

    // OSD uses this constructor so that the transport can be selected from
    // the same JSON configuration used for the rest of OmniStore. TCP is a
    // functional learning path for Docker Desktop; the existing RDMA path
    // remains the default and is unchanged.
    connect_cache(
      ::spdk_cpuset* cpumask,
      boost::property_tree::ptree& conf,
      int sock_id = SPDK_ENV_SOCKET_ID_ANY)
      : _mutex(PTHREAD_MUTEX_INITIALIZER)
      , _shard_cores(core_sharded::get_shard_cores())
      , _transport_mode(parse_transport_mode(conf)) {
        (void)cpumask;
        if (_transport_mode == transport_mode::rdma) {
            auto opts = msg::rdma::client::make_options(conf);
            for (uint32_t i = 0; i < _shard_cores.size(); i++) {
                std::string cli_name = "connect_cache" + std::to_string(i);
                auto transport = std::make_shared<msg::rdma::client>(
                  cli_name, core_sharded::get_thread(i), opts, sock_id);
                _rdma_transports.push_back(transport);
                _tcp_transports.push_back(nullptr);
                transport->start();
                _cache.emplace_back();
            }
        } else {
            auto opts = msg::tcp::client::make_options(conf);
            for (uint32_t i = 0; i < _shard_cores.size(); i++) {
                std::string cli_name = "connect_cache" + std::to_string(i);
                auto transport = std::make_shared<msg::tcp::client>(
                  cli_name, core_sharded::get_thread(i), opts);
                _rdma_transports.push_back(nullptr);
                _tcp_transports.push_back(transport);
                transport->start();
                _cache.emplace_back();
            }
        }
    }

    connect_cache(const connect_cache&) = delete;
    connect_cache& operator=(const connect_cache&) = delete;

    template<typename Callback>
    void create_connect(
      int32_t shard_id,
      int node_id,
      std::string addr,
      uint16_t port,
      Callback&& raft_cb) {
        if (shard_id < 0 || static_cast<size_t>(shard_id) >= _shard_cores.size()) {
            return;
        }

        if (contains(static_cast<uint32_t>(shard_id), node_id)) {
            observability::observe_transport_event(transport_name(), "reconnect");
        }

        auto callback = std::forward<Callback>(raft_cb);
        auto on_connected = [this,
                             shard_id,
                             node_id,
                             address = addr, port,
                             callback = std::move(callback)]
          (bool is_ok, connect_ptr conn, std::shared_ptr<msg::rdma::client::connection> rdma_conn,
           std::shared_ptr<msg::tcp::client::connection> tcp_conn) mutable {
              cached_connection cached{std::move(conn), std::move(rdma_conn), std::move(tcp_conn), address, port};
              if (is_ok) {
                  _cache[shard_id][node_id] = cached;
              }
              invoke_connect_callback(callback, is_ok, cached);
          };

        emplace_connection(shard_id, std::move(addr), port, std::move(on_connected));
    }

    template<typename Callback>
    void create_connect(
      uint32_t shard_id,
      int node_id,
      std::string addr,
      uint16_t port,
      utils::context* ctx,
      Callback&& raft_cb) {
        if (shard_id >= _shard_cores.size()) {
            ctx->complete(err::RAFT_ERR_UNKNOWN);
            return;
        }

        if (contains(shard_id, node_id)) {
            observability::observe_transport_event(transport_name(), "reconnect");
        }

        auto callback = std::forward<Callback>(raft_cb);
        auto on_connected = [this,
                             shard_id,
                             node_id,
                             ctx,
                             address = addr, port,
                             callback = std::move(callback)]
          (bool is_ok, connect_ptr conn, std::shared_ptr<msg::rdma::client::connection> rdma_conn,
           std::shared_ptr<msg::tcp::client::connection> tcp_conn) mutable {
              if (!is_ok) {
                  ctx->complete(err::RAFT_ERR_UNKNOWN);
                  return;
              }

              cached_connection cached{std::move(conn), std::move(rdma_conn), std::move(tcp_conn), address, port};
              _cache[shard_id][node_id] = cached;
              invoke_simple_callback(callback, cached);
              ctx->complete(err::E_SUCCESS);
          };

        emplace_connection(shard_id, std::move(addr), port, std::move(on_connected));
    }

    bool contains(uint32_t shard_id, int node_id) {
        if (shard_id >= _shard_cores.size()) {
            return false;
        }
        return _cache[shard_id].find(node_id) != _cache[shard_id].end();
    }

    connect_ptr get_connect(uint32_t shard_id, int node_id) {
        if (shard_id >= _shard_cores.size()) {
            observability::observe_transport_pool_lookup(transport_name(), false);
            return nullptr;
        }
        auto iter = _cache[shard_id].find(node_id);
        if (iter == _cache[shard_id].end()) {
            observability::observe_transport_pool_lookup(transport_name(), false);
            return nullptr;
        }
        // A short restart may never cross Monitor's heartbeat-down threshold.
        // Immutable PGs have no Raft heartbeat to repair their transport, so
        // the cache itself must reconnect a terminated channel. Endpoint
        // refreshes remain authoritative; an old reconnect cannot replace one.
        if (iter->second.channel->is_terminated()) {
            if (!iter->second.reconnecting) {
                iter->second.reconnecting = true;
                const auto previous = iter->second.channel;
                const auto address = iter->second.address;
                const auto port = iter->second.port;
                observability::observe_transport_event(transport_name(), "reconnect");
                emplace_connection(shard_id, address, port,
                  [this, shard_id, node_id, previous, address, port]
                  (bool ok, connect_ptr channel, std::shared_ptr<msg::rdma::client::connection> rdma,
                   std::shared_ptr<msg::tcp::client::connection> tcp) {
                      auto current = _cache[shard_id].find(node_id);
                      if (current == _cache[shard_id].end() || current->second.channel != previous) return;
                      current->second.reconnecting = false;
                      if (ok) current->second = cached_connection{
                          std::move(channel), std::move(rdma), std::move(tcp), address, port};
                  });
            }
            observability::observe_transport_pool_lookup(transport_name(), false);
            return nullptr; // Retry only after a live channel is installed.
        }
        observability::observe_transport_pool_lookup(transport_name(), true);
        return iter->second.channel;
    }

    template<typename Callback>
    void remove_connect(uint32_t shard_id, int node_id, utils::context* ctx, Callback&& raft_cb) {
        if (shard_id >= _shard_cores.size()) {
            ctx->complete(err::RAFT_ERR_UNKNOWN);
            return;
        }
        auto iter = _cache[shard_id].find(node_id);
        if (iter == _cache[shard_id].end()) {
            ctx->complete(err::RAFT_ERR_UNKNOWN);
            return;
        }

        auto cached = iter->second;
        auto callback = std::forward<Callback>(raft_cb);
        remove_connection(
          shard_id,
          cached,
          [this, node_id, shard_id, ctx, callback = std::move(callback)](bool is_ok) mutable {
              if (!is_ok) {
                  ctx->complete(err::RAFT_ERR_UNKNOWN);
                  return;
              }
              _cache[shard_id].erase(node_id);
              observability::observe_transport_event(transport_name(), "close");
              callback();
              ctx->complete(err::E_SUCCESS);
          });
    }

private:
    enum class transport_mode {
        rdma,
        tcp
    };

    struct cached_connection {
        connect_ptr channel{};
        std::shared_ptr<msg::rdma::client::connection> rdma{};
        std::shared_ptr<msg::tcp::client::connection> tcp{};
        std::string address;
        uint16_t port{0};
        bool reconnecting{false};
    };

    using connection_callback = std::function<void(
      bool,
      connect_ptr,
      std::shared_ptr<msg::rdma::client::connection>,
      std::shared_ptr<msg::tcp::client::connection>)>;

    const char* transport_name() const noexcept {
        return _transport_mode == transport_mode::tcp ? "tcp" : "rdma";
    }

    static transport_mode parse_transport_mode(boost::property_tree::ptree& conf) {
        const auto value = conf.get<std::string>(
          "transport",
          conf.get<std::string>("transport_mode", "rdma"));
        if (value == "tcp") {
            return transport_mode::tcp;
        }
        return transport_mode::rdma;
    }

    template<typename Callback>
    static void invoke_connect_callback(
      Callback& callback,
      bool is_ok,
      const cached_connection& cached) {
        if constexpr (std::is_invocable_v<Callback&, bool, connect_ptr>) {
            callback(is_ok, cached.channel);
        } else if constexpr (std::is_invocable_v<Callback&, bool, msg::rpc_connection*>) {
            callback(is_ok, cached.channel.get());
        } else if constexpr (std::is_invocable_v<Callback&, bool, msg::rdma::client::connection*>) {
            callback(is_ok, cached.rdma.get());
        } else if constexpr (std::is_invocable_v<Callback&, bool, msg::tcp::client::connection*>) {
            callback(is_ok, cached.tcp.get());
        }
    }

    template<typename Callback>
    static void invoke_simple_callback(Callback& callback, const cached_connection& cached) {
        if constexpr (std::is_invocable_v<Callback&, msg::rpc_connection*>) {
            callback(cached.channel.get());
        } else if constexpr (std::is_invocable_v<Callback&, connect_ptr>) {
            callback(cached.channel);
        } else if constexpr (std::is_invocable_v<Callback&, msg::rdma::client::connection*>) {
            callback(cached.rdma.get());
        } else if constexpr (std::is_invocable_v<Callback&, msg::tcp::client::connection*>) {
            callback(cached.tcp.get());
        }
    }

    void emplace_connection(
      uint32_t shard_id,
      std::string addr,
      uint16_t port,
      connection_callback callback) {
        const auto started = std::chrono::steady_clock::now();
        auto wrapped_callback = [this, started, callback = std::move(callback)]
          (bool is_ok,
           connect_ptr conn,
           std::shared_ptr<msg::rdma::client::connection> rdma_conn,
           std::shared_ptr<msg::tcp::client::connection> tcp_conn) mutable {
              const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - started).count();
              observability::observe_transport_connect(
                transport_name(), static_cast<uint64_t>(elapsed), is_ok);
              callback(is_ok, std::move(conn), std::move(rdma_conn), std::move(tcp_conn));
          };
        if (_transport_mode == transport_mode::tcp) {
            _tcp_transports[shard_id]->emplace_connection(
              std::move(addr),
              port,
              [wrapped_callback = std::move(wrapped_callback)]
              (bool is_ok, std::shared_ptr<msg::tcp::client::connection> conn) mutable {
                  auto tcp_conn = std::move(conn);
                  wrapped_callback(is_ok, tcp_conn, nullptr, tcp_conn);
              });
            return;
        }

        _rdma_transports[shard_id]->emplace_connection(
          std::move(addr),
          port,
          [wrapped_callback = std::move(wrapped_callback)]
          (bool is_ok, std::shared_ptr<msg::rdma::client::connection> conn) mutable {
              auto rdma_conn = std::move(conn);
              wrapped_callback(is_ok, rdma_conn, rdma_conn, nullptr);
          });
    }

    void remove_connection(
      uint32_t shard_id,
      const cached_connection& cached,
      std::function<void(bool)> callback) {
        if (_transport_mode == transport_mode::tcp) {
            _tcp_transports[shard_id]->remove_connection(cached.tcp, std::move(callback));
            return;
        }
        _rdma_transports[shard_id]->remove_connection(cached.rdma, std::move(callback));
    }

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
        auto shard_num = _shard_cores.size();
        utils::multi_complete* complete = new utils::multi_complete(shard_num, shard_num, func, nullptr);
        for (uint32_t shard_id = 0; shard_id < shard_num; shard_id++) {
            core_sharded::get_core_sharded().invoke_on(
              shard_id,
              [this, shard_id, complete]() {
                  auto cached_conn_num = _cache[shard_id].size();
                  SPDK_NOTICELOG(
                    "Stopping connect cache shard %u, cached connections=%zu\n",
                    shard_id,
                    cached_conn_num);
                  _cache[shard_id].clear();
                  if (_transport_mode == transport_mode::tcp) {
                      _tcp_transports[shard_id]->stop([complete]() {
                          complete->complete(0);
                      });
                  } else {
                      _rdma_transports[shard_id]->stop([complete]() {
                          complete->complete(0);
                      });
                  }
              });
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

    pthread_mutex_t _mutex;
    transport_mode _transport_mode;
    std::vector<std::shared_ptr<msg::rdma::client>> _rdma_transports;
    std::vector<std::shared_ptr<msg::tcp::client>> _tcp_transports;
    std::vector<uint32_t> _shard_cores;
    std::vector<std::map<int, cached_connection>> _cache;
};
