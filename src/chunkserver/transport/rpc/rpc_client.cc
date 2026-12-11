// SPDX-License-Identifier: MulanPSL-2.0
#include "transport/rpc/rpc_client.h"

#include "transport/rdma/client.h"
#include "transport/tcp/client.h"

namespace msg {
rpc_client::rpc_client(std::string name, spdk_thread* thread,
                       boost::property_tree::ptree& settings, int socket,
                       std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool) {
    if (settings.get<std::string>("transport", settings.get<std::string>("transport_mode", "rdma")) == "tcp") {
        _tcp = std::make_shared<tcp::client>(
          std::move(name), tcp::client::make_options(settings));
    } else {
        _rdma = std::make_shared<rdma::client>(
          std::move(name), thread, rdma::client::make_options(settings), socket,
          std::move(payload_pool));
    }
}

rpc_client::~rpc_client() {
    if (_tcp_client_io_poller) ::spdk_poller_unregister(&_tcp_client_io_poller);
}

void rpc_client::start() {
    if (_tcp) _tcp->start();
    else _rdma->start();
}

void rpc_client::stop(std::optional<std::function<void()>> done) noexcept {
    if (auto tcp = _tcp) {
        if (_tcp_client_io_poller) ::spdk_poller_unregister(&_tcp_client_io_poller);
        tcp->stop(std::move(done));
    } else _rdma->stop(std::move(done));
}

void rpc_client::emplace_connection(std::string address, uint16_t port, connection_callback done) {
    if (auto tcp = _tcp) {
        if (!tcp->is_start()) {
            done(false, nullptr);
            return;
        }
        if (!_tcp_client_io_poller) {
            const auto tcp_client_io_poller = [](void* arg) -> int {
                auto client = static_cast<tcp::client*>(arg)->shared_from_this();
                return client->poll_connections() ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;
            };
            _tcp_client_io_poller =
              ::spdk_poller_register_named(tcp_client_io_poller, tcp.get(), 0, "tcp_client_io_poller");
            if (!_tcp_client_io_poller) {
                done(false, nullptr);
                return;
            }
        }
        tcp->emplace_connection(std::move(address), port, std::move(done));
    } else _rdma->emplace_connection(std::move(address), port, std::move(done));
}

void rpc_client::remove_connection(connection_ptr channel, std::function<void(bool)> done) {
    if (_tcp) _tcp->remove_connection(std::static_pointer_cast<tcp::client::connection>(channel), std::move(done));
    else _rdma->remove_connection(std::static_pointer_cast<rdma::client::connection>(channel), std::move(done));
}
}
