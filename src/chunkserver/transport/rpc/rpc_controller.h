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
#include <memory>
#include <climits>
#include "transport/rpc/response_bytes.h"
#include <utility>

#include <google/protobuf/service.h>

namespace msg {

class rpc_controller : public google::protobuf::RpcController {
public:
    rpc_controller() = default;

    void Reset() override {
        _failed = false;
        _error_reason.clear();
        _peer_address.clear();
        _request_bytes.reset();
        _response_bytes.reset();
        _priority = false;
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

    bool attach_response_bytes(const google::protobuf::Message& message, int number,
                               std::shared_ptr<const char> data, size_t size) {
        return attach_bytes(_response_bytes, message, number, std::move(data), size);
    }

    bool attach_request_bytes(const google::protobuf::Message& message, int number,
                              std::shared_ptr<const char> data, size_t size) {
        return attach_bytes(_request_bytes, message, number, std::move(data), size);
    }

    static std::unique_ptr<response_bytes> take_request_bytes(google::protobuf::RpcController* controller) {
        auto* rpc = dynamic_cast<rpc_controller*>(controller);
        return rpc ? std::move(rpc->_request_bytes) : nullptr;
    }

    void set_priority() noexcept { _priority = true; }
    bool priority() const noexcept { return _priority; }

    const response_bytes* attached_response_bytes() const noexcept { return _response_bytes.get(); }
    std::unique_ptr<response_bytes> take_response_bytes() noexcept { return std::move(_response_bytes); }

private:
    static bool attach_bytes(std::unique_ptr<response_bytes>& bytes, const google::protobuf::Message& message,
                             int number, std::shared_ptr<const char> data, size_t size) {
        const auto* field = message.GetDescriptor()->FindFieldByNumber(number);
        if (bytes || !data || size == 0 || size > INT_MAX || !field ||
            field->type() != google::protobuf::FieldDescriptor::TYPE_BYTES ||
            field->is_repeated() || field->containing_oneof() || field->is_extension() ||
            message.GetReflection()->HasField(message, field)) return false;
        bytes = std::make_unique<response_bytes>(response_bytes{number, std::move(data), size});
        return true;
    }

    std::unique_ptr<response_bytes> _request_bytes;
    bool _priority{};
    std::unique_ptr<response_bytes> _response_bytes;
    bool _failed{false};
    std::string _error_reason{};
    std::string _peer_address{};
};

} // namespace msg
