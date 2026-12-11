#pragma once

#include <cstdint>
#include <string>

namespace msg {
enum class transport_type { tcp, rdma };

struct endpoint {
    transport_type transport;
    std::string address;
    uint16_t port;
    bool operator==(const endpoint&) const = default;
};
}
