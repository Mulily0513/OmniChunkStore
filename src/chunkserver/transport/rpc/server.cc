// SPDX-License-Identifier: MulanPSL-2.0
#include "transport/rpc/server.h"

#include "config/config.h"
#include "runtime/spdk_executor.h"
#include "runtime/utils.h"
#include "transport/rdma/client.h"
#include "transport/rdma/server.h"
#include "transport/rdma/write_ring.h"
#include "transport/tcp/server.h"

#include <iostream>
#include <sstream>

namespace msg {
rpc_server::rpc_server() = default;
rpc_server::~rpc_server() = default;

bool rpc_server::configure(const boost::property_tree::ptree& settings) {
    const auto transport = settings.get<std::string>("transport", "rdma");
    _tcp = transport == "tcp";
    if (_tcp) {
        _address = settings.get<std::string>(
          "osd_address", settings.get<std::string>("tcp_advertise_address", ""));
        if (!_address.empty()) return true;
        std::cerr << "osd_address must be set when transport is tcp\n";
    } else if (transport == "rdma") {
        if (settings.count("rdma_device_name")) return true;
        std::cerr << "rdma_device_name must be set when transport is rdma\n";
    } else {
        std::cerr << "transport must be 'rdma' or 'tcp'\n";
    }
    return false;
}

void rpc_server::resize(uint32_t shards) {
    if (_tcp) {
        _tcp_servers.resize(shards);
    } else {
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
    if (_write_rings) _write_rings->stop();
}

uint32_t rpc_server::count() const {
    return _tcp ? _tcp_servers.size() : _rdma_servers.size();
}

uint16_t rpc_server::port(uint32_t shard) const {
    return _tcp ? _tcp_servers.at(shard)->listen_port() : _rdma_servers.at(shard)->listen_port();
}

void rpc_server::start_shard(uint32_t shard, const std::string& state_dir,
                             const boost::property_tree::ptree& settings,
                             std::span<google::protobuf::Service* const> services) {
    using chunkserver::config::read_state;
    using chunkserver::config::write_state;
    const auto file = state_dir + "/rpc_port_" + std::to_string(shard);
    uint16_t saved_port{};
    if (auto value = read_state(file)) {
        try {
            const auto port = std::stoi(*value);
            if (port > 0 && port <= UINT16_MAX) saved_port = port;
        } catch (const std::logic_error&) {
            // A stale or corrupt port file can be replaced after binding.
        }
    }

    if (_tcp) {
        auto opts = tcp::server::options::make_options(settings);
        opts->bind_address = settings.get<std::string>(
          "tcp_bind_address", settings.get<std::string>("msg_tcp_bind_address", "0.0.0.0"));
        auto& server = _tcp_servers.at(shard);
        server = std::make_unique<tcp::server>(opts, runtime::prepare_blocking_worker);
        server->create_listener(saved_port);
        for (auto* service : services) server->add_service(service);
        server->start();
    } else {
        auto opts = rdma::server::make_options(settings);
        auto& server = _rdma_servers.at(shard);
        server = std::make_unique<rdma::server>(
          spdk_get_thread(), opts, spdk_env_get_socket_id(spdk_env_get_current_core()));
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
        if (shard == 0) _address = opts->bind_address;
    }

    const auto bound = port(shard);
    SPDK_NOTICELOG("Started %s RPC server on shard %u, port %u\n", _tcp ? "TCP" : "RDMA", shard, bound);
    if (!write_state(file, std::to_string(bound))) {
        SPDK_WARNLOG("Could not save RPC port %u for shard %u\n", bound, shard);
    }
}

void rpc_server::stop_shard(uint32_t shard, std::function<void()> done) {
    if (_tcp) {
        if (auto& server = _tcp_servers.at(shard); server) {
            server->stop();
            if (server->drained()) return done();
            struct drain {
                tcp::server* server;
                std::function<void()> done;
                spdk_poller* poller{};
            };
            auto* pending = new drain{server.get(), std::move(done)};
            pending->poller = SPDK_POLLER_REGISTER([](void* arg) {
                auto* active = static_cast<drain*>(arg);
                if (!active->server->drained()) return static_cast<int>(SPDK_POLLER_IDLE);
                spdk_poller_unregister(&active->poller);
                std::unique_ptr<drain> complete(active);
                complete->done();
                return static_cast<int>(SPDK_POLLER_BUSY);
            }, pending, 1000);
            return;
        }
    } else {
        if (auto& server = _rdma_servers.at(shard); server) return server->stop(std::move(done));
    }
    done();
}

std::string rpc_server::describe(const boost::property_tree::ptree& settings) const {
    std::ostringstream text;
    if (_tcp) text << "transport: tcp\ntcp_advertise_address: " << _address << '\n';
    else text << *rdma::server::make_options(settings) << *rdma::client::make_options(settings);
    return text.str();
}
}
