// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include "transport/rpc/rpc_channel.h"
#include "transport/policy.h"

#include <boost/property_tree/ptree_fwd.hpp>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>

struct spdk_thread;
struct spdk_poller;

namespace runtime::memory { class dma_buffer_pool; }

namespace msg {
namespace rdma { class client; }
namespace tcp { class client; }

class rpc_client {
public:
    using connection_ptr = std::shared_ptr<rpc_connection>;
    using connection_callback = std::function<void(bool, connection_ptr)>;

    rpc_client(std::string name, spdk_thread*, boost::property_tree::ptree&, int socket,
               std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool = {});
    ~rpc_client();

    void start();
    void stop(std::optional<std::function<void()>> done = std::nullopt) noexcept;
    void emplace_connection(std::string address, uint16_t port, connection_callback);
    void emplace_connection(endpoint, connection_callback);
    void remove_connection(connection_ptr, std::function<void(bool)>);
    bool supports(transport_type transport) const noexcept;
    transport_policy policy() const noexcept { return _policy; }
    transport_type legacy_transport() const noexcept { return _legacy_transport; }
    const char* transport_name() const noexcept { return _legacy_transport == transport_type::tcp ? "tcp" : "rdma"; }

private:
    transport_policy _policy{};
    transport_type _legacy_transport{};
    std::shared_ptr<rdma::client> _rdma;
    std::shared_ptr<tcp::client> _tcp;
    spdk_poller* _tcp_client_io_poller = nullptr;
};
}
