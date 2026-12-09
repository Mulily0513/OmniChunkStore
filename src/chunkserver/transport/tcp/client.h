/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
#pragma once

#include "transport/rpc/rpc_channel.h"
#include "transport/rpc/rpc_controller.h"
#include "transport/tcp/protocol.h"
#include "transport/tcp/protobuf_frame.h"
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#include "transport/tcp/execution.h"
#include "observability/metrics.h"

#include <google/protobuf/message.h>

#include <cstdio>

#include <arpa/inet.h>
#include <cerrno>
#include <fcntl.h>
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
#include <condition_variable>
#include <deque>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <boost/property_tree/ptree.hpp>

namespace msg::tcp {

class client : public std::enable_shared_from_this<client> {
public:
    struct options {
        std::chrono::milliseconds connect_timeout{std::chrono::seconds{5}};
    };

    static std::shared_ptr<options> make_options(boost::property_tree::ptree& conf) {
        auto result = std::make_shared<options>();
        if (auto value = conf.get_optional<int64_t>("msg_tcp_connect_timeout_ms")) {
            result->connect_timeout = std::chrono::milliseconds{*value};
        }
        return result;
    }

    class connection final
      : public std::enable_shared_from_this<connection>
      , public msg::rpc_connection {
    public:
        connection(const int fd, std::string peer_address, execution executor = {})
          : _fd(fd)
          , _peer_address(std::move(peer_address))
          , _execution(std::move(executor)) {}

        connection(const connection&) = delete;
        connection& operator=(const connection&) = delete;

        ~connection() override {
            stop();
        }

        void start() {
            _writer = std::thread([this] {
                if (_execution.prepare_worker) _execution.prepare_worker();
                write_requests();
            });
            _reader = std::thread([this] {
                if (_execution.prepare_worker) _execution.prepare_worker();
                read_responses();
            });
        }

    bool is_running() const noexcept {
        return _running.load(std::memory_order_acquire);
    }

        bool is_terminated() const noexcept override {
            return !is_running();
        }

        const std::string& peer_address() const noexcept {
            return _peer_address;
        }

        void stop() noexcept {
            _running.store(false, std::memory_order_release);
            _write_cv.notify_all();
            close_socket();
            fail_pending("connection terminated");

            if (_reader.joinable() && std::this_thread::get_id() != _reader.get_id()) {
                _reader.join();
            }
            if (_writer.joinable() && std::this_thread::get_id() != _writer.get_id()) {
                _writer.join();
            }
        }

        void CallMethod(
          const ::google::protobuf::MethodDescriptor* method,
          ::google::protobuf::RpcController* controller,
          const ::google::protobuf::Message* request,
          ::google::protobuf::Message* response,
          ::google::protobuf::Closure* done) override {
            if (!method || !controller || !request || !response || !done) {
                if (controller) {
                    controller->SetFailed("invalid rpc call");
                }
                if (done) {
                    done->Run();
                }
                return;
            }

            pending_call call{controller, response, done};
            call.submitted_at = std::chrono::steady_clock::now();
            const auto request_id = _next_request_id.fetch_add(1, std::memory_order_relaxed);
            const auto serialize_started_at = std::chrono::steady_clock::now();
            const auto service_name = method->service()->full_name();
            const auto method_name = method->name();
            auto bytes = msg::rpc_controller::take_request_bytes(controller);
            const auto body_size = request->ByteSizeLong() + (bytes ? bytes->encoded_size() : 0);
            if (service_name.size() > rpc_max_service_len ||
                method_name.size() > rpc_max_method_len ||
                body_size > rpc_max_body_len) {
                controller->SetFailed("rpc request is too large");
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
                controller->SetFailed("serialize request failed");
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

            bool terminated;
            {
                std::lock_guard<std::mutex> lk(_pending_mutex);
                terminated = !_running.load(std::memory_order_acquire);
                if (!terminated) {
                    _pending.emplace(request_id, call);
                }
            }
            // A failure callback may synchronously remove this connection and
            // call stop()/fail_pending(). Never invoke caller code while holding
            // either transport mutex (Raft heartbeat failures do exactly this).
            if (terminated) {
                controller->SetFailed("connection terminated");
                done->Run();
                return;
            }

            pending_call failed{};
            bool queued = false;
            {
                std::lock_guard<std::mutex> lk(_write_mutex);
                if (!_running.load(std::memory_order_acquire)) {
                    {
                        std::lock_guard<std::mutex> pending_lk(_pending_mutex);
                        auto it = _pending.find(request_id);
                        if (it != _pending.end()) {
                            failed = it->second;
                            _pending.erase(it);
                        }
                    }
                } else {
                    _write_queue.push_back(queued_request{
                      std::move(frame), std::chrono::steady_clock::now(), std::move(bytes)});
                    queued = true;
                }
            }
            if (!queued) {
                // fail_pending() may already own completion; only the thread
                // that removed this request from _pending may finish it here.
                if (failed.done) {
                    failed.controller->SetFailed("connection terminated");
                    failed.done->Run();
                }
                return;
            }
            _write_cv.notify_one();
        }

    private:
        struct pending_call {
            ::google::protobuf::RpcController* controller{nullptr};
            ::google::protobuf::Message* response{nullptr};
            ::google::protobuf::Closure* done{nullptr};
            std::chrono::steady_clock::time_point submitted_at{};
        };

        struct queued_request {
            std::string frame{};
            std::chrono::steady_clock::time_point queued_at{};
            std::unique_ptr<msg::response_bytes> bytes;

            bool write(int fd) {
                if (!bytes) return write_full(fd, frame.data(), frame.size());
                return detail::write_buffers(
                  {{frame.data(), frame.size()}, {const_cast<char*>(bytes->data.get()), bytes->size}}, 2,
                  [fd](const msghdr& message) { return ::sendmsg(fd, &message, MSG_NOSIGNAL); });
            }
        };

        void read_responses() noexcept {
            while (_running.load(std::memory_order_acquire)) {
                rpc_frame_header header{};
                if (!read_full(_fd, &header, sizeof(header))) {
                    break;
                }
                const auto response_frame_read_started_at = std::chrono::steady_clock::now();

                uint16_t flags{};
                uint64_t request_id{};
                uint32_t service_len{};
                uint32_t method_len{};
                uint32_t body_len{};
                uint32_t status{};
                if (!decode_header(
                      header,
                      &flags,
                      &request_id,
                      &service_len,
                      &method_len,
                      &body_len,
                      &status) ||
                    (flags & rpc_flag_response) == 0 ||
                    service_len != 0 || method_len != 0) {
                    break;
                }

                std::string body(body_len, '\0');
                if (body_len > 0 && !read_full(_fd, body.data(), body.size())) {
                    break;
                }

                pending_call call{};
                {
                    std::lock_guard<std::mutex> lk(_pending_mutex);
                    auto it = _pending.find(request_id);
                    if (it == _pending.end()) {
                        continue;
                    }
                    call = it->second;
                    _pending.erase(it);
                }

                const auto response_read_result = status == 0 ? 0 : 1;
                observability::observe_stage(
                  "tcp_rpc", "response_frame_read",
                  std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - response_frame_read_started_at).count(),
                  response_read_result);
                observability::observe_stage(
                  "tcp_rpc", "round_trip",
                  std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - call.submitted_at).count(),
                  response_read_result);

                dispatch_completion(
                  std::move(call),
                  status,
                  body,
                  status != 0 ? "remote rpc failed" : "parse rpc response failed");
            }

            bool expected = true;
            _running.compare_exchange_strong(expected, false);
            _write_cv.notify_all();
            fail_pending("connection closed");
            close_socket();
        }

        void write_requests() noexcept {
            while (true) {
                queued_request request;
                {
                    std::unique_lock<std::mutex> lk(_write_mutex);
                    _write_cv.wait(lk, [this] {
                        return !_running.load(std::memory_order_acquire) || !_write_queue.empty();
                    });
                    if (!_running.load(std::memory_order_acquire)) {
                        _write_queue.clear();
                        return;
                    }
                    request = std::move(_write_queue.front());
                    _write_queue.pop_front();
                }

                observability::observe_stage(
                  "tcp_rpc", "request_queue_wait",
                  std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - request.queued_at).count(),
                  0);
                const auto write_started_at = std::chrono::steady_clock::now();
                const bool write_ok = request.write(_fd);
                observability::observe_stage(
                  "tcp_rpc", "request_send",
                  std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - write_started_at).count(),
                  write_ok ? 0 : 1);
                if (!write_ok) {
                    _running.store(false, std::memory_order_release);
                    _write_cv.notify_all();
                    fail_pending("send rpc request failed");
                    close_socket();
                    return;
                }
            }
        }

        void close_socket() noexcept {
            bool expected = false;
            if (!_socket_closed.compare_exchange_strong(expected, true)) {
                return;
            }
            ::shutdown(_fd, SHUT_RDWR);
            ::close(_fd);
        }

        struct completion_context {
            std::shared_ptr<connection> owner{};
            pending_call call{};
            uint32_t status{0};
            std::string body{};
            std::string error{};
            std::chrono::steady_clock::time_point enqueued_at{};
        };

        static void run_completion(void* arg) noexcept {
            auto context = std::unique_ptr<completion_context>{
              static_cast<completion_context*>(arg)};
            observability::observe_stage(
              "tcp_rpc", "callback_wait",
              std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - context->enqueued_at).count(),
              context->status == 0 ? 0 : 1);
            context->owner->complete_call(
              std::move(context->call),
              context->status,
              std::move(context->body),
              context->error.c_str());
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

        void dispatch_completion(
          pending_call call,
          const uint32_t status,
          std::string body,
          const char* error) noexcept {
            if (!_execution.post_completion) {
                complete_call(std::move(call), status, std::move(body), error);
                return;
            }

            auto context = std::make_unique<completion_context>();
            context->owner = shared_from_this();
            context->call = std::move(call);
            context->status = status;
            context->body = std::move(body);
            context->error = error;
            context->enqueued_at = std::chrono::steady_clock::now();
            auto* raw_context = context.release();
            if (_execution.post_completion(run_completion, raw_context) != 0) {
                // A rejected dispatch cannot safely fall back to the reader
                // thread: the callback's request state belongs to the executor.
                std::unique_ptr<completion_context> abandoned{raw_context};
                std::fprintf(stderr, "drop RPC completion for %s: executor unavailable\n",
                             _peer_address.c_str());
            }
        }

        void fail_pending(const char* reason) noexcept {
            std::vector<pending_call> pending;
            {
                std::lock_guard<std::mutex> lk(_pending_mutex);
                for (const auto& [_, call] : _pending) {
                    pending.push_back(call);
                }
                _pending.clear();
            }
            for (auto& call : pending) {
                dispatch_completion(std::move(call), 1, {}, reason);
            }
        }

        int _fd{-1};
        std::string _peer_address{};
        execution _execution;
        std::atomic<bool> _running{true};
        std::atomic<bool> _socket_closed{false};
        std::atomic<uint64_t> _next_request_id{1};
        std::mutex _write_mutex{};
        std::condition_variable _write_cv{};
        std::deque<queued_request> _write_queue{};
        std::mutex _pending_mutex{};
        std::unordered_map<uint64_t, pending_call> _pending{};
        std::thread _writer{};
        std::thread _reader{};
    };

    using connection_callback = std::function<void(bool, std::shared_ptr<connection>)>;

    client(std::string name, std::shared_ptr<options> opts, execution executor = {})
      : _name(std::move(name))
      , _opts(std::move(opts))
      , _execution(std::move(executor)) {}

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
        std::vector<std::shared_ptr<connection>> connections;
        {
            std::lock_guard<std::mutex> lk(_connections_mutex);
            connections.swap(_connections);
        }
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

        addrinfo hints{};
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;
        addrinfo* result = nullptr;
        const auto port_string = std::to_string(port);
        if (::getaddrinfo(address.c_str(), port_string.c_str(), &hints, &result) != 0) {
            callback(false, nullptr);
            return;
        }

        auto attempt = std::make_unique<connect_attempt>(result, std::move(address), std::move(callback));
        if (start_next_address(*attempt) == dial_status::pending) {
            _connecting.push_back(std::move(attempt));
            return;
        }
        finish_connection(std::move(attempt));
    }

    bool poll_connections() {
        for (auto iter = _connecting.begin(); iter != _connecting.end(); ++iter) {
            auto& attempt = **iter;
            pollfd descriptor{attempt.fd, POLLOUT, 0};
            const auto ready = ::poll(&descriptor, 1, 0);
            if ((ready == 0 || (ready < 0 && errno == EINTR)) &&
                std::chrono::steady_clock::now() < attempt.deadline) continue;

            int error = 0;
            socklen_t error_size = sizeof(error);
            if (!(ready > 0 && (descriptor.revents & POLLOUT) &&
                  ::getsockopt(attempt.fd, SOL_SOCKET, SO_ERROR, &error, &error_size) == 0 &&
                  error == 0 && make_blocking(attempt.fd))) {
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

    void remove_connection(
      std::shared_ptr<connection> connection_ptr,
      std::function<void(bool)> callback) {
        if (!connection_ptr) {
            callback(false);
            return;
        }
        connection_ptr->stop();
        {
            std::lock_guard<std::mutex> lk(_connections_mutex);
            _connections.erase(
              std::remove(_connections.begin(), _connections.end(), connection_ptr),
              _connections.end());
        }
        callback(true);
    }

private:
    enum class dial_status { pending, finished };

    struct connect_attempt {
        connect_attempt(addrinfo* result, std::string peer, connection_callback done)
          : addresses(result, ::freeaddrinfo), next(result), address(std::move(peer)), callback(std::move(done)) {}

        ~connect_attempt() {
            if (fd >= 0) ::close(fd);
        }

        std::unique_ptr<addrinfo, decltype(&::freeaddrinfo)> addresses;
        addrinfo* next;
        std::string address;
        connection_callback callback;
        std::chrono::steady_clock::time_point deadline{};
        int fd{-1};
    };

    static bool make_blocking(int fd) {
        const auto flags = ::fcntl(fd, F_GETFL, 0);
        return flags >= 0 && ::fcntl(fd, F_SETFL, flags & ~O_NONBLOCK) == 0;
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
                const auto minimum = std::chrono::milliseconds{1};
                attempt.deadline = std::chrono::steady_clock::now() +
                  (_opts ? std::max(minimum, _opts->connect_timeout) : minimum);
                return dial_status::pending;
            }
            if (result == 0 && make_blocking(fd)) {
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

        auto channel = std::make_shared<connection>(attempt->fd, std::move(attempt->address), _execution);
        attempt->fd = -1;
        channel->start();
        {
            std::lock_guard<std::mutex> lk(_connections_mutex);
            _connections.push_back(channel);
        }
        attempt->callback(true, std::move(channel));
    }

    std::string _name{};
    std::shared_ptr<options> _opts{};
    execution _execution;
    std::atomic<bool> _started{false};
    std::list<std::unique_ptr<connect_attempt>> _connecting{};
    std::mutex _connections_mutex{};
    std::vector<std::shared_ptr<connection>> _connections{};
};

} // namespace msg::tcp
