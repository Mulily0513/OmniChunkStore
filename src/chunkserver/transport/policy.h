#pragma once

#include "transport/endpoint.h"

#include <stdexcept>
#include <string_view>

namespace msg {
enum class transport_policy { tcp, rdma, automatic };

inline transport_policy parse_transport_policy(std::string_view value) {
    if (value == "tcp") return transport_policy::tcp;
    if (value == "rdma") return transport_policy::rdma;
    if (value == "auto") return transport_policy::automatic;
    throw std::invalid_argument{"transport policy must be tcp, rdma or auto"};
}

inline bool permits(transport_policy policy, transport_type transport) noexcept {
    return policy == transport_policy::automatic ||
      (policy == transport_policy::tcp && transport == transport_type::tcp) ||
      (policy == transport_policy::rdma && transport == transport_type::rdma);
}

inline transport_type preferred_transport(transport_policy policy, bool rdma_available) noexcept {
    if (policy == transport_policy::rdma || (policy == transport_policy::automatic && rdma_available))
        return transport_type::rdma;
    return transport_type::tcp;
}
}
