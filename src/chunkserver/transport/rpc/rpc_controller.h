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
#include "transport/rpc/payload.h"
#include <utility>

#include <google/protobuf/service.h>

namespace msg {

class rpc_controller : public google::protobuf::RpcController {
public:
    enum class failure_kind { none, not_sent, unknown, unsupported, rejected };

    rpc_controller() = default;

    void Reset() override {
        _failure = failure_kind::none;
        _error_reason.clear();
        _peer_address.clear();
        _request_bytes.reset();
        _response_bytes.reset();
        _priority = false;
        _accept_external_response = false;
        _shared_response_slot = false;
        _response_slot_unavailable = false;
    }

    bool Failed() const override { return _failure != failure_kind::none; }
    failure_kind failure() const noexcept { return _failure; }

    std::string ErrorText() const override { return _error_reason; }

    // Per-request Protobuf cancellation is unsupported. Transport deadlines
    // and connection shutdown deliver the terminal completion.
    void StartCancel() override {}

    void SetFailed(const std::string& error) override {
        _failure = failure_kind::unknown;
        _error_reason = error;
    }

    static void fail_unsent(google::protobuf::RpcController* controller, const std::string& error) {
        fail(controller, failure_kind::not_sent, error);
    }

    static void fail(google::protobuf::RpcController* controller, failure_kind kind, const std::string& error) {
        if (auto* rpc = dynamic_cast<rpc_controller*>(controller)) {
            rpc->_failure = kind;
            rpc->_error_reason = error;
        } else {
            controller->SetFailed(error);
        }
    }

    bool IsCanceled() const override { return false; }

    void NotifyOnCancel(::google::protobuf::Closure* /* callback */) override {}

    void attach_peer_address(std::string peer_address) {
        _peer_address = std::move(peer_address);
    }

    const std::string& peer_address() const noexcept {
        return _peer_address;
    }

    enum class direction { request, response };

    bool attach_payload(direction side, const google::protobuf::Message& message, rpc_payload payload) {
        return attach_bytes(side == direction::request ? _request_bytes : _response_bytes, message, std::move(payload));
    }

    bool attach_response_bytes(const google::protobuf::Message& message, int number,
                               std::shared_ptr<const char> data, size_t size) {
        return attach_payload(direction::response, message, {number, std::move(data), size});
    }

    bool attach_request_bytes(const google::protobuf::Message& message, int number,
                              std::shared_ptr<const char> data, size_t size) {
        return attach_payload(direction::request, message, {number, std::move(data), size});
    }

    static std::unique_ptr<rpc_payload> take_request_bytes(google::protobuf::RpcController* controller) {
        auto* rpc = dynamic_cast<rpc_controller*>(controller);
        return rpc ? std::move(rpc->_request_bytes) : nullptr;
    }

    void accept_external_response(bool shared_slot = false) noexcept {
        _accept_external_response = true;
        _shared_response_slot = shared_slot;
    }
    bool accepts_external_response() const noexcept { return _accept_external_response; }
    bool shared_response_slot() const noexcept { return _shared_response_slot; }
    void mark_response_slot_unavailable() noexcept { _response_slot_unavailable = true; }
    bool response_slot_unavailable() const noexcept { return _response_slot_unavailable; }

    void set_priority() noexcept { _priority = true; }
    bool priority() const noexcept { return _priority; }

    const rpc_payload* attached_response_bytes() const noexcept { return _response_bytes.get(); }
    std::unique_ptr<rpc_payload> take_response_bytes() noexcept { return std::move(_response_bytes); }

private:
    bool _accept_external_response{};
    bool _shared_response_slot{};
    bool _response_slot_unavailable{};

    static bool attach_bytes(std::unique_ptr<rpc_payload>& bytes, const google::protobuf::Message& message,
                             rpc_payload payload) {
        const auto* field = message.GetDescriptor()->FindFieldByNumber(payload.field_number);
        if (bytes || !payload.data || payload.size == 0 || payload.size > INT_MAX || !field ||
            field->type() != google::protobuf::FieldDescriptor::TYPE_BYTES ||
            field->is_repeated() || field->containing_oneof() || field->is_extension() ||
            message.GetReflection()->HasField(message, field)) return false;
        bytes = std::make_unique<rpc_payload>(std::move(payload));
        return true;
    }

    std::unique_ptr<rpc_payload> _request_bytes;
    bool _priority{};
    std::unique_ptr<rpc_payload> _response_bytes;
    failure_kind _failure{failure_kind::none};
    std::string _error_reason{};
    std::string _peer_address{};
};

} // namespace msg
