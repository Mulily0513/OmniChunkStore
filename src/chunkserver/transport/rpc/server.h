// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include "transport/endpoint.h"

#include <boost/property_tree/ptree_fwd.hpp>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <vector>

struct spdk_poller;

namespace runtime::memory { class dma_buffer_pool; }

namespace google::protobuf { class Service; class RpcController; class MessageLite; }

namespace msg {
namespace tcp { class server; }
namespace rdma { class server; class write_ring_registry; }

class rpc_server {
public:
    rpc_server();
    ~rpc_server();

    bool configure(const boost::property_tree::ptree& settings);
    void resize(uint32_t shards,
                const std::vector<std::shared_ptr<runtime::memory::dma_buffer_pool>>& payload_pools = {});
    void start_shard(uint32_t shard, const std::string& state_dir,
                     const boost::property_tree::ptree& settings,
                     std::span<google::protobuf::Service* const> services);
    void stop_shard(uint32_t shard, std::function<void()> done);
    struct remote_slot {
        uint64_t address;
        uint32_t key;
        uint32_t capacity;
    };
    int acquire_write_ring(google::protobuf::RpcController*, uint32_t count, uint32_t size,
                           uint64_t lease_us, uint64_t& id, std::vector<remote_slot>&);
    int parse_write_ring(google::protobuf::RpcController*, uint64_t id, uint32_t slot,
                         uint32_t size, google::protobuf::MessageLite&);
    void stop_write_rings();
    uint32_t count() const;
    uint16_t port(uint32_t shard) const;
    std::vector<endpoint> endpoints(uint32_t shard) const;
    const std::string& address() const { return _address; }
    std::string describe(const boost::property_tree::ptree& settings) const;

private:
    bool _tcp{};
    bool _listen_tcp{};
    bool _listen_rdma{};
    std::string _address;
    std::string _tcp_address;
    std::string _rdma_address;
    void start_listener(transport_type, uint32_t, const std::string&,
                        const boost::property_tree::ptree&, std::span<google::protobuf::Service* const>);
    std::string _rdma_bind_address;
    std::vector<std::unique_ptr<tcp::server>> _tcp_servers;
    std::vector<spdk_poller*> _tcp_server_io_pollers;
    std::vector<std::unique_ptr<rdma::server>> _rdma_servers;
    std::vector<std::weak_ptr<runtime::memory::dma_buffer_pool>> _payload_pools;
    std::unique_ptr<rdma::write_ring_registry> _write_rings;
};
}
