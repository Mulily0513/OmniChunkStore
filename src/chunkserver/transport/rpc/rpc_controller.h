/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
#pragma once

#include <string>
#include <climits>
#include <utility>
#include "transport/rpc/response_bytes.h"

#include <google/protobuf/service.h>

struct ibv_pd;

namespace msg {

class rpc_controller : public google::protobuf::RpcController {
public:
    rpc_controller() = default;

    void Reset() override {
        _failed = false;
        _error_reason.clear();
        _peer_address.clear();
    }

    bool Failed() const override { return _failed; }

    std::string ErrorText() const override { return _error_reason; }

    void StartCancel() override {}

    void SetFailed(const std::string& error) override {
        _failed = true;
        _error_reason = error;
    }

    bool IsCanceled() const override { return false; }

    void NotifyOnCancel(::google::protobuf::Closure* /* callback */) override {}

    void attach_peer_address(std::string peer_address) {
        _peer_address = std::move(peer_address);
    }

    const std::string& peer_address() const noexcept {
        return _peer_address;
    }

    // Unsupported transports keep using the generated message's owned string.
    virtual bool attach_response_bytes(const google::protobuf::Message&, int,
        std::shared_ptr<const char>, size_t) { return false; }

private:
    bool _failed{false};
    std::string _error_reason{};
    std::string _peer_address{};
};

namespace rdma {

class rpc_controller : public msg::rpc_controller {

public:

    rpc_controller() = default;

public:

    virtual void Reset() override {
        msg::rpc_controller::Reset();
        _pd = nullptr;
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

    void attach_peer_address(std::string peer_address) {
        msg::rpc_controller::attach_peer_address(std::move(peer_address));
    }

    const std::string& peer_address() const noexcept {
        return msg::rpc_controller::peer_address();
    }

private:
    ::ibv_pd* _pd{nullptr};
};

} // namespace rdma

namespace tcp {

class rpc_controller : public msg::rpc_controller {
public:
    rpc_controller() = default;

    void Reset() override {
        msg::rpc_controller::Reset();
        _response_bytes.reset();
    }

    bool attach_response_bytes(const google::protobuf::Message& message, int number,
        std::shared_ptr<const char> data, size_t size) override {
        const auto* field = message.GetDescriptor()->FindFieldByNumber(number);
        if (_response_bytes || !data || size == 0 || size > INT_MAX || !field ||
            field->type() != google::protobuf::FieldDescriptor::TYPE_BYTES ||
            field->is_repeated() || field->containing_oneof() || field->is_extension() ||
            message.GetReflection()->HasField(message, field)) return false;
        _response_bytes = std::make_unique<response_bytes>(response_bytes{number, std::move(data), size});
        return true;
    }

    std::unique_ptr<response_bytes> take_response_bytes() {
        return std::move(_response_bytes);
    }

private:
    std::unique_ptr<response_bytes> _response_bytes;
};

} // namespace tcp
} // namespace msg
