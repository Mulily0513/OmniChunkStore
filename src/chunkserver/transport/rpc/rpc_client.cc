// SPDX-License-Identifier: MulanPSL-2.0
#include "transport/rpc/rpc_client.h"

#include "transport/rdma/client.h"
#include "transport/tcp/client.h"

namespace msg {
rpc_client::rpc_client(std::string name, spdk_thread* thread,
                       boost::property_tree::ptree& settings, int socket,
                       std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool) {
    const auto legacy = settings.get<std::string>("transport", settings.get<std::string>("transport_mode", "rdma"));
    if (legacy != "tcp" && legacy != "rdma") throw std::invalid_argument{"invalid legacy transport"};
    if (settings.get<std::string>("communication.replication.rpc", "omni") != "omni")
        throw std::invalid_argument{"replication requires Omni RPC"};
    _legacy_transport = legacy == "tcp" ? transport_type::tcp : transport_type::rdma;
    _policy = parse_transport_policy(settings.get<std::string>("communication.replication.transport", legacy));
    if (permits(_policy, transport_type::tcp)) {
        _tcp = std::make_shared<tcp::client>(
          name, tcp::client::make_options(settings));
    }
    if (permits(_policy, transport_type::rdma) &&
        (_policy == transport_policy::rdma || settings.count("rdma_device_name"))) {
        try {
            _rdma = std::make_shared<rdma::client>(
              std::move(name), thread, rdma::client::make_options(settings), socket,
              std::move(payload_pool));
        } catch (const rdma::unavailable& err) {
            if (_policy != transport_policy::automatic) throw;
            SPDK_WARNLOG("Optional outbound RDMA backend unavailable: %s\n", err.what());
        }
    }
}

rpc_client::~rpc_client() {
    if (_tcp_client_io_poller) ::spdk_poller_unregister(&_tcp_client_io_poller);
}

void rpc_client::start() {
    if (_tcp) _tcp->start();
    if (_rdma) _rdma->start();
}

void rpc_client::stop(std::optional<std::function<void()>> done) noexcept {
    auto tcp = _tcp;
    auto rdma = _rdma;
    if (_tcp_client_io_poller) ::spdk_poller_unregister(&_tcp_client_io_poller);
    if (tcp && rdma) {
        tcp->stop([rdma = std::move(rdma), done = std::move(done)]() mutable {
            rdma->stop(std::move(done));
        });
    } else if (tcp) tcp->stop(std::move(done));
    else if (rdma) rdma->stop(std::move(done));
    else if (done) (*done)();
}

bool rpc_client::supports(transport_type transport) const noexcept {
    return transport == transport_type::tcp ? bool(_tcp) : bool(_rdma);
}

void rpc_client::emplace_connection(std::string address, uint16_t port, connection_callback done) {
    emplace_connection(endpoint{_legacy_transport, std::move(address), port}, std::move(done));
}

void rpc_client::emplace_connection(endpoint peer, connection_callback done) {
    if (!supports(peer.transport) || peer.address.empty() || !peer.port) {
        done(false, nullptr);
        return;
    }
    if (peer.transport == transport_type::tcp) {
        auto tcp = _tcp;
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
        tcp->emplace_connection(std::move(peer.address), peer.port, std::move(done));
    } else _rdma->emplace_connection(std::move(peer.address), peer.port, std::move(done));
}

void rpc_client::remove_connection(connection_ptr channel, std::function<void(bool)> done) {
    if (auto connection = std::dynamic_pointer_cast<tcp::client::connection>(channel); _tcp && connection)
        _tcp->remove_connection(std::move(connection), std::move(done));
    else if (auto connection = std::dynamic_pointer_cast<rdma::client::connection>(channel); _rdma && connection)
        _rdma->remove_connection(std::move(connection), std::move(done));
    else if (done) done(false);
}
}
