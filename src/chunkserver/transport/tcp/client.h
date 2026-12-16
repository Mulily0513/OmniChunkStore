/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
#pragma once

#include "transport/address_lookup.h"
#include "transport/rpc/rpc_channel.h"
#include "transport/rpc/rpc_controller.h"
#include "transport/tcp/protocol.h"
#include "transport/tcp/protobuf_frame.h"
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#include "runtime/observability/io_metrics.h"

#include <google/protobuf/message.h>

#include <cstdio>

#include <arpa/inet.h>
#include <cerrno>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <list>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <boost/property_tree/ptree.hpp>

namespace msg::tcp {

class client : public std::enable_shared_from_this<client> {
public:
    struct options {
        std::chrono::milliseconds connect_timeout{std::chrono::seconds{5}};
        std::chrono::milliseconds rpc_timeout{std::chrono::seconds{5}};
        size_t max_in_flight{64};
    };

    static std::shared_ptr<options> make_options(boost::property_tree::ptree& conf) {
        auto result = std::make_shared<options>();
        if (auto value = conf.get_optional<int64_t>("msg_tcp_connect_timeout_ms")) {
            result->connect_timeout = std::chrono::milliseconds{*value};
        }
        result->rpc_timeout = std::chrono::milliseconds{
          std::max<int64_t>(1, conf.get<int64_t>("msg_tcp_rpc_timeout_ms", 5000))};
        result->max_in_flight = std::max<size_t>(1, conf.get<size_t>("msg_tcp_max_in_flight", 64));
        return result;
    }

    // Submission, polling and shutdown run on the owning Shard thread.
    class connection final : public msg::rpc_connection {
    public:
        connection(int fd, std::string peer_address)
          : connection(fd, std::move(peer_address), options{}) {}

        connection(int fd, std::string peer_address, const options& opts)
          : _fd(fd)
          , _peer_address(std::move(peer_address))
          , _rpc_timeout(opts.rpc_timeout)
          , _max_in_flight(opts.max_in_flight) {}

        connection(const connection&) = delete;
        connection& operator=(const connection&) = delete;

        ~connection() override {
            stop();
        }

        bool is_running() const noexcept { return _fd >= 0; }
        bool is_terminated() const noexcept override { return !is_running(); }

        bool poll() {
            if (!is_running()) return false;
            const bool expired = expire_requests();
            const bool sent = is_running() && poll_send();
            return (is_running() && poll_receive()) || sent || expired;
        }

        const std::string& peer_address() const noexcept {
            return _peer_address;
        }

        void stop() noexcept {
            if (!is_running()) return;
            const auto fd = std::exchange(_fd, -1);
            ::shutdown(fd, SHUT_RDWR);
            ::close(fd);
            _send_vectors.clear();
            _write_queue.clear();
            _body = {};
            decltype(_pending) pending;
            pending.swap(_pending);
            for (const auto& [_, call] : pending)
                complete_call(call, 1, {}, "connection terminated");
        }

        void CallMethod(
          const ::google::protobuf::MethodDescriptor* method,
          ::google::protobuf::RpcController* controller,
          const ::google::protobuf::Message* request,
          ::google::protobuf::Message* response,
          ::google::protobuf::Closure* done) override {
            if (!method || !controller || !request || !response || !done) {
                if (controller) {
                    msg::rpc_controller::fail_unsent(controller, "invalid rpc call");
                }
                if (done) {
                    done->Run();
                }
                return;
            }

            if (!is_running() || _pending.size() >= _max_in_flight || _write_queue.size() >= _max_in_flight) {
                msg::rpc_controller::fail_unsent(controller, is_running() ? "rpc request queue full" : "connection terminated");
                done->Run();
                return;
            }

            pending_call call{controller, response, done};
            call.submitted_at = std::chrono::steady_clock::now();
            const auto request_id = _next_request_id++;
            const auto serialize_started_at = std::chrono::steady_clock::now();
            const auto service_name = method->service()->full_name();
            const auto method_name = method->name();
            auto bytes = msg::rpc_controller::take_request_bytes(controller);
            const auto body_size = request->ByteSizeLong() + (bytes ? bytes->encoded_size() : 0);
            if (service_name.size() > rpc_max_service_len ||
                method_name.size() > rpc_max_method_len ||
                body_size > rpc_max_body_len) {
                msg::rpc_controller::fail_unsent(controller, "rpc request is too large");
                done->Run();
                return;
            }
            const auto header = make_header(
              0, request_id, static_cast<uint32_t>(service_name.size()),
              static_cast<uint32_t>(method_name.size()), static_cast<uint32_t>(body_size));
            std::string frame;
            frame.reserve(sizeof(header) + service_name.size() + method_name.size() + body_size -
                          (bytes ? bytes->size : 0));
            frame.append(reinterpret_cast<const char*>(&header), sizeof(header));
            frame.append(service_name);
            frame.append(method_name);
            // Protobuf writes directly into the final frame; no intermediate
            // body allocation and no second full-payload frame copy.
            if (!request->AppendToString(&frame)) {
                observability::observe_stage("tcp_rpc", "request_serialize", 0, 1);
                msg::rpc_controller::fail_unsent(controller, "serialize request failed");
                done->Run();
                return;
            }
            if (bytes) {
                google::protobuf::io::StringOutputStream stream(&frame);
                google::protobuf::io::CodedOutputStream output(&stream);
                bytes->write_prefix(output);
            }
            observability::observe_stage(
              "tcp_rpc", "request_serialize",
              std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - serialize_started_at).count(), 0);

            _pending.emplace(request_id, call);
            _next_deadline = std::min(_next_deadline, call.submitted_at + _rpc_timeout);
            _write_queue.push_back({request_id, std::move(frame), std::chrono::steady_clock::now(), std::move(bytes)});
        }

    private:
        struct pending_call {
            ::google::protobuf::RpcController* controller{nullptr};
            ::google::protobuf::Message* response{nullptr};
            ::google::protobuf::Closure* done{nullptr};
            std::chrono::steady_clock::time_point submitted_at{};
        };

        struct queued_request {
            uint64_t id{};
            std::string frame{};
            std::chrono::steady_clock::time_point queued_at{};
            std::unique_ptr<msg::rpc_payload> bytes;

        };

        bool expire_requests() {
            const auto now = std::chrono::steady_clock::now();
            if (now < _next_deadline) return false;
            _next_deadline = std::chrono::steady_clock::time_point::max();
            std::vector<pending_call> expired;
            for (auto iter = _pending.begin(); iter != _pending.end();) {
                const auto deadline = iter->second.submitted_at + _rpc_timeout;
                if (deadline <= now) {
                    expired.push_back(iter->second);
                    iter = _pending.erase(iter);
                } else {
                    _next_deadline = std::min(_next_deadline, deadline);
                    ++iter;
                }
            }
            // Keep a partially transmitted frame intact for stream framing.
            // Its eventual response will have no matching call.
            for (const auto& call : expired) complete_call(call, 1, {}, "rpc request timed out");
            return !expired.empty();
        }

        bool poll_send() {
            if (_write_queue.empty()) return false;
            auto& request = _write_queue.front();
            if (_send_vectors.empty()) {
                if (!_pending.contains(request.id)) {
                    _write_queue.pop_front();
                    return true;
                }
                _send_vectors.push_back({request.frame.data(), request.frame.size()});
                if (request.bytes)
                    _send_vectors.push_back({const_cast<char*>(request.bytes->data.get()), request.bytes->size});
                _first_vector = 0;
                _send_started = std::chrono::steady_clock::now();
                observability::observe_stage("tcp_rpc", "request_queue_wait",
                  std::chrono::duration_cast<std::chrono::microseconds>(_send_started - request.queued_at).count(), 0);
            }
            const auto result = detail::send_buffers(_send_vectors, _first_vector, 2,
              [this](const msghdr& msg) { return ::sendmsg(_fd, &msg, MSG_NOSIGNAL | MSG_DONTWAIT); }, detail::poll_send_budget);
            if (result == detail::send_result::done || result == detail::send_result::failed) {
                observability::observe_stage("tcp_rpc", "request_send",
                  std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - _send_started).count(),
                  result == detail::send_result::failed);
                _send_vectors.clear();
                _write_queue.pop_front();
                if (result == detail::send_result::failed) stop();
            }
            return result != detail::send_result::blocked;
        }

        bool poll_receive() {
            const auto size = _reading_body ? _body.size() : sizeof(_header);
            auto* data = _reading_body ? _body.data() : reinterpret_cast<char*>(&_header);
            auto received = ::recv(_fd, data + _received, std::min(size - _received, size_t{64 * 1024}), MSG_DONTWAIT);
            if (received < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) return false;
            if (received <= 0) {
                stop();
                return true;
            }
            _received += static_cast<size_t>(received);
            if (_received != size) return true;
            if (!_reading_body) {
                uint16_t flags{};
                uint32_t service_len{}, method_len{}, body_len{};
                if (!decode_header(_header, &flags, &_response_id, &service_len, &method_len, &body_len, &_status) ||
                    (flags & rpc_flag_response) == 0 || service_len != 0 || method_len != 0) {
                    stop();
                    return true;
                }
                _response_started = std::chrono::steady_clock::now();
                if (body_len != 0) {
                    _body.resize(body_len);
                    _received = 0;
                    _reading_body = true;
                    return true;
                }
            }

            _received = 0;
            _reading_body = false;
            auto body = std::exchange(_body, {});
            const auto iter = _pending.find(_response_id);
            if (iter == _pending.end()) return true;
            const auto call = iter->second;
            _pending.erase(iter);
            const auto now = std::chrono::steady_clock::now();
            observability::observe_stage("tcp_rpc", "response_frame_read",
              std::chrono::duration_cast<std::chrono::microseconds>(now - _response_started).count(), _status != 0);
            observability::observe_stage("tcp_rpc", "round_trip",
              std::chrono::duration_cast<std::chrono::microseconds>(now - call.submitted_at).count(), _status != 0);
            complete_call(call, _status, std::move(body),
                          _status != 0 ? "remote rpc failed" : "parse rpc response failed");
            return true;
        }

        void complete_call(
          pending_call call,
          const uint32_t status,
          std::string body,
          const char* error) noexcept {
            const auto parse_started_at = std::chrono::steady_clock::now();
            int parse_result = status == 0 ? 0 : 1;
            if (status != 0) {
                call.controller->SetFailed(error);
            } else if (!body.empty() &&
                       !call.response->ParseFromArray(body.data(), static_cast<int>(body.size()))) {
                parse_result = 1;
                call.controller->SetFailed(error);
            }
            observability::observe_stage(
              "tcp_rpc", "response_parse",
              std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - parse_started_at).count(),
              parse_result);
            call.done->Run();
        }

        int _fd{-1};
        std::string _peer_address;
        const std::chrono::milliseconds _rpc_timeout;
        const size_t _max_in_flight;
        std::chrono::steady_clock::time_point _next_deadline = std::chrono::steady_clock::time_point::max();
        uint64_t _next_request_id{1};
        std::deque<queued_request> _write_queue;
        std::unordered_map<uint64_t, pending_call> _pending;
        std::vector<iovec> _send_vectors;
        size_t _first_vector{};
        std::chrono::steady_clock::time_point _send_started{};
        rpc_frame_header _header{};
        std::string _body;
        size_t _received{};
        bool _reading_body{};
        uint64_t _response_id{};
        uint32_t _status{};
        std::chrono::steady_clock::time_point _response_started{};
    };

    using connection_callback = std::function<void(bool, std::shared_ptr<connection>)>;

    client(std::string name, std::shared_ptr<options> opts)
      : _name(std::move(name))
      , _opts(std::move(opts)) {}

    client(const client&) = delete;
    client& operator=(const client&) = delete;

    ~client() noexcept {
        stop();
    }

    void start(std::optional<std::function<void()>> on_start_cb = std::nullopt) {
        _started.store(true, std::memory_order_release);
        if (on_start_cb) {
            (*on_start_cb)();
        }
    }

    bool is_start() const noexcept {
        return _started.load(std::memory_order_acquire);
    }

    void stop(std::optional<std::function<void()>> on_stop_cb = std::nullopt) noexcept {
        _started.store(false, std::memory_order_release);
        decltype(_connecting) connecting;
        connecting.swap(_connecting);
        decltype(_connections) connections;
        connections.swap(_connections);
        for (auto& connection : connections) {
            connection->stop();
        }
        for (auto& attempt : connecting) {
            auto callback = std::move(attempt->callback);
            attempt.reset();
            callback(false, nullptr);
        }
        if (on_stop_cb) {
            (*on_stop_cb)();
        }
    }

    void emplace_connection(
      std::string address,
      const uint16_t port,
      connection_callback callback) {
        if (!is_start()) {
            callback(false, nullptr);
            return;
        }

        auto attempt = std::make_unique<connect_attempt>(std::move(address), port, std::move(callback));
        auto& lookup = *attempt->lookup;
        addrinfo numeric_hints = lookup.hints;
        numeric_hints.ai_flags |= AI_NUMERICHOST;
        if (::getaddrinfo(lookup.host.c_str(), lookup.service.c_str(), &numeric_hints, &lookup.request.ar_result) != 0) {
            if (!address_lookup::start_async(attempt->lookup)) {
                attempt->callback(false, nullptr);
                return;
            }
            attempt->deadline = connect_deadline();
            _connecting.push_back(std::move(attempt));
            return;
        }

        attempt->next = lookup.request.ar_result;
        if (start_next_address(*attempt) == dial_status::pending) {
            _connecting.push_back(std::move(attempt));
            return;
        }
        finish_connection(std::move(attempt));
    }

    bool poll_connections() {
        bool busy = poll_connecting();
        const auto count = std::min(size_t{64}, _connections.size());
        for (size_t i = 0; i < count && !_connections.empty(); ++i) {
            auto connection = _connections.front();
            _connections.splice(_connections.end(), _connections, _connections.begin());
            busy |= connection->poll();
            if (!connection->is_running()) _connections.remove(connection);
        }
        return busy;
    }

private:
    bool poll_connecting() {
        const auto count = std::min(size_t{64}, _connecting.size());
        for (size_t i = 0; i < count; ++i) {
            auto iter = _connecting.begin();
            _connecting.splice(_connecting.end(), _connecting, iter);
            auto& attempt = **iter;
            if (attempt.fd < 0) {
                if (attempt.lookup->ready.load(std::memory_order_acquire)) {
                    attempt.next = attempt.lookup->request.ar_result;
                    if (start_next_address(attempt) == dial_status::pending) continue;
                } else if (std::chrono::steady_clock::now() < attempt.deadline) {
                    continue;
                }
                auto completed = std::move(*iter);
                _connecting.erase(iter);
                finish_connection(std::move(completed));
                return true;
            }
            pollfd descriptor{attempt.fd, POLLOUT, 0};
            const auto ready = ::poll(&descriptor, 1, 0);
            if ((ready == 0 || (ready < 0 && errno == EINTR)) &&
                std::chrono::steady_clock::now() < attempt.deadline) continue;

            int error = 0;
            socklen_t error_size = sizeof(error);
            if (!(ready > 0 && (descriptor.revents & POLLOUT) &&
                  ::getsockopt(attempt.fd, SOL_SOCKET, SO_ERROR, &error, &error_size) == 0 &&
                  error == 0)) {
                ::close(std::exchange(attempt.fd, -1));
                if (start_next_address(attempt) == dial_status::pending) continue;
            }

            auto completed = std::move(*iter);
            _connecting.erase(iter);
            finish_connection(std::move(completed));
            return true;
        }
        return false;
    }

public:
    void remove_connection(
      std::shared_ptr<connection> connection_ptr,
      std::function<void(bool)> callback) {
        if (!connection_ptr) {
            callback(false);
            return;
        }
        _connections.remove(connection_ptr);
        connection_ptr->stop();
        callback(true);
    }

private:
    enum class dial_status { pending, finished };

    struct connect_attempt {
        connect_attempt(std::string peer, uint16_t port, connection_callback done)
          : lookup(std::make_shared<address_lookup>(std::move(peer), port)), callback(std::move(done)) {}

        ~connect_attempt() {
            if (fd >= 0) ::close(fd);
        }

        std::shared_ptr<address_lookup> lookup;
        addrinfo* next{};
        connection_callback callback;
        std::chrono::steady_clock::time_point deadline{};
        int fd{-1};
    };

    std::chrono::steady_clock::time_point connect_deadline() const {
        const auto minimum = std::chrono::milliseconds{1};
        return std::chrono::steady_clock::now() +
          (_opts ? std::max(minimum, _opts->connect_timeout) : minimum);
    }

    dial_status start_next_address(connect_attempt& attempt) const {
        while (attempt.next) {
            const auto* entry = attempt.next;
            attempt.next = entry->ai_next;
            const auto fd = ::socket(entry->ai_family, entry->ai_socktype | SOCK_NONBLOCK, entry->ai_protocol);
            if (fd < 0) continue;
            int one = 1;
            ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

            const auto result = ::connect(fd, entry->ai_addr, entry->ai_addrlen);
            if (result != 0 && errno == EINPROGRESS) {
                attempt.fd = fd;
                attempt.deadline = connect_deadline();
                return dial_status::pending;
            }
            if (result == 0) {
                attempt.fd = fd;
                break;
            }
            ::close(fd);
        }
        return dial_status::finished;
    }

    void finish_connection(std::unique_ptr<connect_attempt> attempt) {
        if (attempt->fd < 0) {
            attempt->callback(false, nullptr);
            return;
        }

        auto channel = std::make_shared<connection>(attempt->fd, attempt->lookup->host, _opts ? *_opts : options{});
        attempt->fd = -1;
        _connections.push_back(channel);
        attempt->callback(true, std::move(channel));
    }

    std::string _name{};
    std::shared_ptr<options> _opts{};
    std::atomic<bool> _started{false};
    std::list<std::unique_ptr<connect_attempt>> _connecting{};
    std::list<std::shared_ptr<connection>> _connections{};
};

} // namespace msg::tcp
