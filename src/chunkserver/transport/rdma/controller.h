// SPDX-License-Identifier: MulanPSL-2.0
#pragma once
#include "transport/rpc/rpc_controller.h"

struct ibv_pd;

namespace msg {
namespace rdma {

class rpc_controller : public msg::rpc_controller {

public:

    rpc_controller() = default;

public:

    virtual void Reset() override {
        msg::rpc_controller::Reset();
        _pd = nullptr;
        _connection.reset();
    }

    bool is_peer_terminating() noexcept {
        return Failed() && ErrorText() == "terminating";
    }

    void attach_pd(::ibv_pd* pd) noexcept {
        _pd = pd;
    }

    ::ibv_pd* pd() const noexcept {
        return _pd;
    }

    void attach_connection(const std::shared_ptr<void>& connection) noexcept { _connection = connection; }
    std::shared_ptr<void> connection() const noexcept { return _connection.lock(); }

private:
    std::weak_ptr<void> _connection;
    ::ibv_pd* _pd{nullptr};
};

} // namespace rdma

} // namespace msg
