/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
#pragma once

#include "transport/rdma/client.h"
#include "transport/tcp/client.h"
#include "runtime/spdk_executor.h"

#include <boost/property_tree/ptree.hpp>

#include <functional>
#include <memory>
#include <optional>
#include <string>

namespace msg {

// Common client facade for the protobuf RPC data path.  RDMA and TCP expose
// the same RpcChannel to generated stubs; only RDMA has the optional write
// ring fast path, which is intentionally kept outside this facade.
class rpc_client : public std::enable_shared_from_this<rpc_client> {
public:
    enum class transport_mode {
        rdma,
        tcp
    };

    using connection_ptr = std::shared_ptr<msg::rpc_connection>;
    using connection_callback = std::function<void(bool, connection_ptr)>;

    rpc_client(
      std::string name,
      ::spdk_thread* thread,
      boost::property_tree::ptree& conf,
      const int sock_id = SPDK_ENV_SOCKET_ID_ANY)
      : _mode(parse_transport_mode(conf)) {
        if (_mode == transport_mode::tcp) {
            tcp::execution executor{.prepare_worker = runtime::prepare_blocking_worker};
            if (thread) executor.post_completion = runtime::spdk_executor{thread};
            _tcp = std::make_shared<tcp::client>(
              std::move(name), tcp::client::make_options(conf), std::move(executor));
        } else {
            _rdma = std::make_shared<msg::rdma::client>(
              std::move(name),
              thread,
              msg::rdma::client::make_options(conf),
              sock_id);
        }
    }

    rpc_client(
      std::string name,
      ::spdk_thread* thread,
      std::shared_ptr<msg::rdma::client::options> opts,
      const int sock_id = SPDK_ENV_SOCKET_ID_ANY)
      : _mode(transport_mode::rdma)
      , _rdma(std::make_shared<msg::rdma::client>(
          std::move(name), thread, std::move(opts), sock_id)) {}

    rpc_client(const rpc_client&) = delete;
    rpc_client& operator=(const rpc_client&) = delete;

    ~rpc_client() noexcept {
        stop();
    }

    bool is_rdma() const noexcept { return _mode == transport_mode::rdma; }
    bool is_tcp() const noexcept { return _mode == transport_mode::tcp; }

    bool is_start() const noexcept {
        return _mode == transport_mode::tcp ? _tcp->is_start() : _rdma->is_start();
    }

    void start(std::optional<std::function<void()>> on_start = std::nullopt) {
        if (_mode == transport_mode::tcp) {
            _tcp->start(std::move(on_start));
        } else {
            _rdma->start(std::move(on_start));
        }
    }

    void stop(std::optional<std::function<void()>> on_stop = std::nullopt) noexcept {
        if (_mode == transport_mode::tcp) {
            _tcp->stop(std::move(on_stop));
        } else {
            _rdma->stop(std::move(on_stop));
        }
    }

    void emplace_connection(
      std::string address,
      const uint16_t port,
      connection_callback callback) {
        if (_mode == transport_mode::tcp) {
            _tcp->emplace_connection(
              std::move(address),
              port,
              [callback = std::move(callback)](
                bool ok,
                std::shared_ptr<msg::tcp::client::connection> connection) mutable {
                  callback(ok, std::move(connection));
              });
            return;
        }

        _rdma->emplace_connection(
          std::move(address),
          port,
          [callback = std::move(callback)](
            bool ok,
            std::shared_ptr<msg::rdma::client::connection> connection) mutable {
              callback(ok, std::move(connection));
          });
    }

private:
    static transport_mode parse_transport_mode(boost::property_tree::ptree& conf) {
        const auto value = conf.get<std::string>(
          "transport",
          conf.get<std::string>("transport_mode", "rdma"));
        return value == "tcp" ? transport_mode::tcp : transport_mode::rdma;
    }

    transport_mode _mode{transport_mode::rdma};
    std::shared_ptr<msg::rdma::client> _rdma{};
    std::shared_ptr<msg::tcp::client> _tcp{};
};

} // namespace msg
