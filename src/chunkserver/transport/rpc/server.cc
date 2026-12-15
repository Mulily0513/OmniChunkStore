// SPDX-License-Identifier: MulanPSL-2.0
#include "transport/rpc/server.h"

#include "runtime/config/config.h"
#include "runtime/utils.h"
#include "transport/rdma/client.h"
#include "transport/rdma/server.h"
#include "transport/rdma/write_ring.h"
#include "transport/tcp/server.h"

#include <iostream>
#include <netdb.h>
#include <sstream>

namespace msg {
rpc_server::rpc_server() = default;
rpc_server::~rpc_server() = default;

bool rpc_server::configure(const boost::property_tree::ptree& settings) {
    if (settings.get<std::string>("communication.monitor.rpc", "grpc") != "grpc" ||
        settings.get<std::string>("communication.monitor.transport", "tcp") != "tcp") {
        std::cerr << "Monitor communication requires gRPC over TCP\n";
        return false;
    }
    const auto transport = settings.get<std::string>("transport", settings.get<std::string>("transport_mode", "rdma"));
    if (transport != "tcp" && transport != "rdma") {
        std::cerr << "transport must be 'rdma' or 'tcp'\n";
        return false;
    }
    _tcp = transport == "tcp";
    _listen_tcp = _tcp;
    _listen_rdma = !_tcp;
    if (auto listeners = settings.get_child_optional("communication.listen")) {
        _listen_tcp = _listen_rdma = false;
        for (const auto& [key, value] : *listeners) {
            const auto protocol = value.get_value<std::string>();
            if (key.empty() && protocol == "tcp" && !_listen_tcp) _listen_tcp = true;
            else if (key.empty() && protocol == "rdma" && !_listen_rdma) _listen_rdma = true;
            else {
                std::cerr << "communication.listen must contain unique tcp or rdma values\n";
                return false;
            }
        }
        if (!_listen_tcp && !_listen_rdma) {
            std::cerr << "communication.listen must not be empty\n";
            return false;
        }
        if (_tcp ? !_listen_tcp : !_listen_rdma) _tcp = _listen_tcp;
    }
    if (_listen_tcp) {
        _tcp_address = settings.get<std::string>("tcp_advertise_address", settings.get<std::string>("osd_address", ""));
        if (_tcp_address.empty()) {
            std::cerr << "tcp_advertise_address or osd_address must be set for TCP\n";
            return false;
        }
    }
    if (_listen_rdma) {
        if (!settings.count("rdma_device_name")) {
            std::cerr << "rdma_device_name must be set when transport is rdma\n";
            return false;
        }
        auto bind = settings.get<std::string>("msg_server_bind_address", "");
        _rdma_address = settings.get<std::string>("rdma_advertise_address", bind);
        _address = _tcp ? _tcp_address : _rdma_address;
        if (bind.empty()) return true;

        // configure() runs before spdk_app_start. Keep the advertised hostname
        // while all Shards share a resolved numeric bind address.
        rdma_addrinfo hints{};
        hints.ai_flags = RAI_PASSIVE;
        hints.ai_port_space = RDMA_PS_TCP;
        hints.ai_qp_type = IBV_QPT_RC;
        rdma_addrinfo* resolved = nullptr;
        const int rc = rdma_getaddrinfo(bind.c_str(), "0", &hints, &resolved);
        std::unique_ptr<rdma_addrinfo, decltype(&rdma_freeaddrinfo)> addresses(resolved, rdma_freeaddrinfo);
        char numeric[NI_MAXHOST];
        if (rc != 0 || !addresses || !addresses->ai_src_addr ||
            ::getnameinfo(addresses->ai_src_addr, addresses->ai_src_len,
                          numeric, sizeof(numeric), nullptr, 0, NI_NUMERICHOST) != 0) {
            std::cerr << "Cannot resolve RDMA listen address " << bind << '\n';
            return false;
        }
        _rdma_bind_address = numeric;
    }
    _address = _tcp ? _tcp_address : _rdma_address;
    return true;
}

void rpc_server::resize(
  uint32_t shards,
  const std::vector<std::shared_ptr<runtime::memory::dma_buffer_pool>>& payload_pools) {
    _payload_pools.assign(payload_pools.begin(), payload_pools.end());
    if (_listen_tcp) {
        _tcp_servers.resize(shards);
        _tcp_server_io_pollers.resize(shards);
    }
    if (_listen_rdma) {
        _write_rings = std::make_unique<rdma::write_ring_registry>();
        _rdma_servers.resize(shards);
    }
}

int rpc_server::acquire_write_ring(google::protobuf::RpcController* controller, uint32_t count,
                                   uint32_t size, uint64_t lease_us, uint64_t& id,
                                   std::vector<remote_slot>& slots) {
    if (!_write_rings) return -EINVAL;
    int rc{};
    const auto queue = _write_rings->acquire(controller, count, size, lease_us, rc);
    if (!queue) return rc;
    id = queue->id();
    slots.reserve(queue->buffers().size());
    for (const auto& slot : queue->buffers()) {
        slots.push_back({slot.remote_address(), slot.remote_key(), slot.capacity()});
    }
    return 0;
}

int rpc_server::parse_write_ring(google::protobuf::RpcController* controller, uint64_t id,
                                 uint32_t slot, uint32_t size, google::protobuf::MessageLite& message) {
    return _write_rings ? _write_rings->parse_slot(controller, id, slot, size, message) : -EINVAL;
}

void rpc_server::stop_write_rings() {
    if (_write_rings) {
        _write_rings->stop();
        _write_rings.reset();
    }
}

uint32_t rpc_server::count() const {
    return _tcp ? _tcp_servers.size() : _rdma_servers.size();
}

uint16_t rpc_server::port(uint32_t shard) const {
    return _tcp ? _tcp_servers.at(shard)->listen_port() : _rdma_servers.at(shard)->listen_port();
}

std::vector<endpoint> rpc_server::endpoints(uint32_t shard) const {
    std::vector<endpoint> result;
    if (_listen_tcp) result.push_back({transport_type::tcp, _tcp_address, _tcp_servers.at(shard)->listen_port()});
    if (_listen_rdma) result.push_back({transport_type::rdma, _rdma_address, _rdma_servers.at(shard)->listen_port()});
    return result;
}

void rpc_server::start_shard(uint32_t shard, const std::string& state_dir,
                             const boost::property_tree::ptree& settings,
                             std::span<google::protobuf::Service* const> services) {
    if (_listen_tcp) start_listener(transport_type::tcp, shard, state_dir, settings, services);
    if (_listen_rdma) start_listener(transport_type::rdma, shard, state_dir, settings, services);
}

void rpc_server::start_listener(transport_type protocol, uint32_t shard, const std::string& state_dir,
                                const boost::property_tree::ptree& settings,
                                std::span<google::protobuf::Service* const> services) {
    using chunkserver::config::read_state;
    using chunkserver::config::write_state;
    const bool tcp = protocol == transport_type::tcp;
    const auto file = state_dir + (tcp == _tcp ? "/rpc_port_" : tcp ? "/rpc_tcp_port_" : "/rpc_rdma_port_") + std::to_string(shard);
    uint16_t saved_port{};
    if (auto value = read_state(file)) {
        try {
            const auto port = std::stoi(*value);
            if (port > 0 && port <= UINT16_MAX) saved_port = port;
        } catch (const std::logic_error&) {
            // A stale or corrupt port file can be replaced after binding.
        }
    }

    if (tcp) {
        auto opts = tcp::server::options::make_options(settings);
        opts->bind_address = settings.get<std::string>(
          "tcp_bind_address", settings.get<std::string>("msg_tcp_bind_address", "0.0.0.0"));
        auto& server = _tcp_servers.at(shard);
        server = std::make_unique<tcp::server>(opts);
        server->create_listener(saved_port);
        for (auto* service : services) server->add_service(service);
        server->start_polled();
        const auto tcp_server_io_poller = [](void* arg) {
            return static_cast<int>(static_cast<tcp::server*>(arg)->poll() ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE);
        };
        _tcp_server_io_pollers.at(shard) =
          spdk_poller_register_named(tcp_server_io_poller, server.get(), 0, "tcp_server_io_poller");
        if (!_tcp_server_io_pollers.at(shard)) {
            server.reset();
            throw std::runtime_error{"register tcp_server_io_poller failed"};
        }
    } else {
        auto opts = rdma::server::make_options(settings);
        opts->bind_address = _rdma_bind_address;
        auto& server = _rdma_servers.at(shard);
        server = std::make_unique<rdma::server>(
          spdk_get_thread(), opts, spdk_env_get_socket_id(spdk_env_get_current_core()),
          shard < _payload_pools.size() ? _payload_pools[shard].lock() : nullptr);
        for (auto* service : services) server->add_service(service);

        constexpr int first_port = 9000;
        constexpr int port_count = 1001;
        const auto first = utils::random_int(first_port, first_port + port_count - 1);
        for (int attempt = saved_port ? -1 : 0; ; ++attempt) {
            const auto candidate = attempt < 0 ? saved_port :
              first_port + (first - first_port + attempt) % port_count;
            try {
                server->create_listener(candidate);
                server->start();
                break;
            } catch (const rdma::bindException& error) {
                if (error.code() != EADDRINUSE || attempt == port_count - 1) throw;
            }
        }
        if (shard == 0 && _rdma_address.empty()) {
            _rdma_address = opts->bind_address;
            if (!_tcp) _address = _rdma_address;
        }
    }

    const auto bound = tcp ? _tcp_servers.at(shard)->listen_port() : _rdma_servers.at(shard)->listen_port();
    SPDK_NOTICELOG("Started %s RPC server on shard %u, port %u\n", tcp ? "TCP" : "RDMA", shard, bound);
    if (!write_state(file, std::to_string(bound))) {
        SPDK_WARNLOG("Could not save RPC port %u for shard %u\n", bound, shard);
    }
}

void rpc_server::stop_shard(uint32_t shard, std::function<void()> done) {
    const bool tcp = _listen_tcp && _tcp_servers.at(shard) && _tcp_server_io_pollers.at(shard);
    const bool rdma = _listen_rdma && _rdma_servers.at(shard);
    if (!tcp && !rdma) return done();
    auto remaining = std::make_shared<unsigned>(unsigned(tcp) + unsigned(rdma));
    auto finish = [remaining, done = std::move(done)] {
        if (--*remaining == 0) done();
    };
    if (tcp) {
        _tcp_servers.at(shard)->begin_drain(std::chrono::seconds{5}, [this, shard, finish] {
            spdk_poller_unregister(&_tcp_server_io_pollers.at(shard));
            finish();
        });
    }
    if (rdma) _rdma_servers.at(shard)->stop(std::move(finish));
}

std::string rpc_server::describe(const boost::property_tree::ptree& settings) const {
    std::ostringstream text;
    if (_tcp) text << "transport: tcp\ntcp_advertise_address: " << _address << '\n';
    else text << *rdma::server::make_options(settings) << *rdma::client::make_options(settings);
    return text.str();
}
}
