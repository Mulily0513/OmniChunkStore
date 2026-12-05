/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
#pragma once

#include "transport/rpc/rpc_controller.h"
#include "transport/tcp/protocol.h"
#include "transport/tcp/protobuf_frame.h"
#include "observability/metrics.h"

#include <spdk/log.h>
#include <spdk/env.h>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <google/protobuf/service.h>

#include <boost/property_tree/ptree.hpp>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <condition_variable>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace msg::tcp {

class server {
public:
    struct options {
        std::string bind_address{"0.0.0.0"};
        uint16_t port{0};
        int listen_backlog{1024};

        static std::shared_ptr<options> make_options(boost::property_tree::ptree& conf) {
            auto result = std::make_shared<options>();
            if (auto value = conf.get_child_optional("msg_tcp_bind_address")) {
                result->bind_address = value->get_value<std::string>();
            }
            if (auto value = conf.get_child_optional("msg_tcp_listen_backlog")) {
                result->listen_backlog = value->get_value<int>();
            }
            return result;
        }
    };

    explicit server(std::shared_ptr<options> opts)
      : _opts(std::move(opts)) {}

    server(const server&) = delete;
    server& operator=(const server&) = delete;

    ~server() noexcept {
        stop();
    }

    void add_service(::google::protobuf::Service* service) {
        if (service) {
            std::lock_guard<std::mutex> lk(_services_mutex);
            _services.push_back(service);
        }
    }

    void create_listener(const uint16_t port) {
        if (_listen_fd >= 0) {
            throw std::runtime_error{"TCP listener already created"};
        }

        _listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
        if (_listen_fd < 0) {
            throw std::runtime_error{"create TCP socket failed"};
        }

        int one = 1;
        ::setsockopt(_listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(port);
        if (_opts->bind_address.empty() || _opts->bind_address == "0.0.0.0") {
            address.sin_addr.s_addr = htonl(INADDR_ANY);
        } else if (::inet_pton(AF_INET, _opts->bind_address.c_str(), &address.sin_addr) != 1) {
            ::close(_listen_fd);
            _listen_fd = -1;
            throw std::runtime_error{"invalid TCP bind address"};
        }

        if (::bind(_listen_fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0 ||
            ::listen(_listen_fd, _opts->listen_backlog) != 0) {
            ::close(_listen_fd);
            _listen_fd = -1;
            throw std::runtime_error{"bind TCP listener failed"};
        }

        sockaddr_in actual{};
        socklen_t actual_len = sizeof(actual);
        if (::getsockname(_listen_fd, reinterpret_cast<sockaddr*>(&actual), &actual_len) == 0) {
            _port = ntohs(actual.sin_port);
        } else {
            _port = port;
        }
    }

    void start() {
        if (_listen_fd < 0) {
            throw std::runtime_error{"TCP listener has not been created"};
        }
        bool expected = false;
        if (!_running.compare_exchange_strong(expected, true)) {
            return;
        }
        _accept_thread = std::thread([this] {
            // This blocking worker must not inherit the caller's SPDK
            // single-reactor affinity. Connection workers inherit this mask.
            ::spdk_unaffinitize_thread();
            ::pthread_setname_np(::pthread_self(), "omni_tcp_accept");
            accept_connections();
        });
    }

    void stop(std::function<void()> callback = {}) noexcept {
        bool expected = true;
        if (_running.compare_exchange_strong(expected, false)) {
            if (_listen_fd >= 0) {
                ::shutdown(_listen_fd, SHUT_RDWR);
                ::close(_listen_fd);
                _listen_fd = -1;
            }

            std::vector<std::shared_ptr<connection_state>> connections;
            {
                std::lock_guard<std::mutex> lk(_connections_mutex);
                connections = _connections;
            }
            for (auto& connection : connections) {
                connection->stop();
            }

            if (_accept_thread.joinable() && std::this_thread::get_id() != _accept_thread.get_id()) {
                _accept_thread.join();
            }

            std::vector<std::thread> threads;
            {
                std::lock_guard<std::mutex> lk(_connections_mutex);
                threads.swap(_connection_threads);
                _connections.clear();
            }
            for (auto& thread : threads) {
                if (thread.joinable() && std::this_thread::get_id() != thread.get_id()) {
                    thread.join();
                }
            }
        }
        if (callback) {
            callback();
        }
    }

    uint16_t listen_port() const noexcept { return _port; }

private:
    struct connection_state {
        explicit connection_state(const int value)
          : fd(value) {}

        struct queued_response {
            std::string frame{};
            std::unique_ptr<protobuf_frame> segmented{};
            std::chrono::steady_clock::time_point queued_at{};
        };

        ~connection_state() noexcept {
            stop();
        }

        void start() {
            writer = std::thread([this] {
                ::pthread_setname_np(::pthread_self(), "omni_tcp_tx");
                write_responses();
            });
        }

        void stop() noexcept {
            // Server shutdown and the socket reader may stop this connection
            // together. std::thread::join is not safe for concurrent callers.
            std::lock_guard<std::mutex> stop_lock(stop_mutex);
            running.store(false, std::memory_order_release);
            write_cv.notify_all();
            close_socket();
            if (writer.joinable() && std::this_thread::get_id() != writer.get_id()) {
                writer.join();
            }
            std::lock_guard<std::mutex> write_lock(write_mutex);
            write_queue.clear();
        }

        bool enqueue_response(std::string frame) noexcept {
            return enqueue_response(queued_response{std::move(frame)});
        }

        bool enqueue_response(queued_response response) noexcept {
            std::lock_guard<std::mutex> lk(write_mutex);
            if (!running.load(std::memory_order_acquire)) {
                return false;
            }
            response.queued_at = std::chrono::steady_clock::now();
            write_queue.push_back(std::move(response));
            write_cv.notify_one();
            return true;
        }

    private:
        void close_socket() noexcept {
            bool expected = false;
            if (!socket_closed.compare_exchange_strong(expected, true)) {
                return;
            }
            ::shutdown(fd, SHUT_RDWR);
            ::close(fd);
        }

        void write_responses() noexcept {
            while (true) {
                queued_response response;
                {
                    std::unique_lock<std::mutex> lk(write_mutex);
                    write_cv.wait(lk, [this] {
                        return !running.load(std::memory_order_acquire) || !write_queue.empty();
                    });
                    if (!running.load(std::memory_order_acquire)) {
                        write_queue.clear();
                        return;
                    }
                    response = std::move(write_queue.front());
                    write_queue.pop_front();
                }

                observability::observe_stage(
                  "tcp_rpc_server", "response_queue_wait",
                  std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - response.queued_at).count(),
                  0);

                const auto write_started_at = std::chrono::steady_clock::now();
                const bool write_ok = response.segmented ? response.segmented->write(fd) :
                    write_full(fd, response.frame.data(), response.frame.size());
                observability::observe_stage(
                  "tcp_rpc_server", "response_send",
                  std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - write_started_at).count(),
                  write_ok ? 0 : 1);
                if (!write_ok) {
                    running.store(false, std::memory_order_release);
                    write_cv.notify_all();
                    close_socket();
                    return;
                }
            }
        }

    public:
        int fd{-1};
        std::atomic<bool> running{true};
        std::atomic<bool> socket_closed{false};
        std::mutex stop_mutex{};
        std::mutex write_mutex{};
        std::condition_variable write_cv{};
        std::deque<queued_response> write_queue{};
        std::thread writer{};
    };

    class response_closure final : public ::google::protobuf::Closure {
    public:
        response_closure(
          std::shared_ptr<connection_state> connection,
          const uint64_t request_id,
          std::unique_ptr<::google::protobuf::Message> request,
          std::unique_ptr<::google::protobuf::Message> response,
          std::shared_ptr<msg::tcp::rpc_controller> controller)
          : _connection(std::move(connection))
          , _request_id(request_id)
          , _request(std::move(request))
          , _response(std::move(response))
          , _controller(std::move(controller)) {}

        void Run() override {
            const auto serialize_started_at = std::chrono::steady_clock::now();
            auto bytes = _controller->take_response_bytes();
            const auto body_size = _response->ByteSizeLong() + (bytes ? bytes->encoded_size() : 0);
            bool successful = !_controller->Failed() && body_size <= rpc_max_body_len;
            const auto header = make_header(
              rpc_flag_response, _request_id, 0, 0,
              successful ? static_cast<uint32_t>(body_size) : 0, successful ? 0 : 1);
            connection_state::queued_response response;
            if (successful && (bytes || body_size >= 256 * 1024)) {
                response.segmented = std::make_unique<protobuf_frame>(header, std::move(_response), std::move(bytes));
                successful = response.segmented->serialize(body_size);
            } else {
                response.frame.reserve(sizeof(header) + (successful ? body_size : 0));
                response.frame.append(reinterpret_cast<const char*>(&header), sizeof(header));
                if (successful) successful = _response->AppendToString(&response.frame);
            }
            if (!successful) {
                response.segmented.reset();
                const auto error_header = make_header(rpc_flag_response, _request_id, 0, 0, 0, 1);
                response.frame.assign(reinterpret_cast<const char*>(&error_header), sizeof(error_header));
            }
            const auto serialize_us = std::chrono::duration_cast<std::chrono::microseconds>(
              std::chrono::steady_clock::now() - serialize_started_at).count();
            observability::observe_stage(
              "tcp_rpc_server", "response_serialize", serialize_us, successful ? 0 : 1);
            // Encoded message bytes, not application payload length.
            observability::observe_object_stage(
              "tcp_rpc_server", "response_serialize", body_size, serialize_us, successful ? 0 : 1);
            SPDK_DEBUGLOG(osd,
              "tcp-rpc response request_id=%lu success=%d body=%zu\n",
              static_cast<unsigned long>(_request_id), successful ? 1 : 0, body_size);
            if (!_connection->enqueue_response(std::move(response))) {
                _connection->running.store(false, std::memory_order_release);
            }
            delete this;
        }

        const ::google::protobuf::Message* request() const noexcept {
            return _request.get();
        }

        ::google::protobuf::Message* response() const noexcept {
            return _response.get();
        }

    private:
        std::shared_ptr<connection_state> _connection{};
        uint64_t _request_id{0};
        std::unique_ptr<::google::protobuf::Message> _request{};
        std::unique_ptr<::google::protobuf::Message> _response{};
        std::shared_ptr<msg::tcp::rpc_controller> _controller{};
    };

    void accept_connections() noexcept {
        while (_running.load(std::memory_order_acquire)) {
            sockaddr_in peer{};
            socklen_t peer_len = sizeof(peer);
            const auto fd = ::accept(
              _listen_fd,
              reinterpret_cast<sockaddr*>(&peer),
              &peer_len);
            if (fd < 0) {
                if (_running.load(std::memory_order_acquire)) {
                    continue;
                }
                break;
            }

            int one = 1;
            ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
            auto connection = std::make_shared<connection_state>(fd);
            connection->start();
            {
                std::lock_guard<std::mutex> lk(_connections_mutex);
                _connections.push_back(connection);
                _connection_threads.emplace_back([this, connection] {
                    ::pthread_setname_np(::pthread_self(), "omni_tcp_rx");
                    serve_connection(connection);
                });
            }
        }
    }

    ::google::protobuf::Service* find_service(const std::string& name) const {
        std::lock_guard<std::mutex> lk(_services_mutex);
        for (auto* service : _services) {
            const auto* descriptor = service->GetDescriptor();
            if (name == descriptor->full_name() || name == descriptor->name()) {
                return service;
            }
        }
        return nullptr;
    }

    void serve_connection(const std::shared_ptr<connection_state>& connection) noexcept {
        while (_running.load(std::memory_order_acquire) &&
               connection->running.load(std::memory_order_acquire)) {
            rpc_frame_header header{};
            if (!read_full(connection->fd, &header, sizeof(header))) {
                break;
            }
            const auto request_frame_read_started_at = std::chrono::steady_clock::now();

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
                flags != 0 || status != 0) {
                break;
            }

            std::string service_name(service_len, '\0');
            std::string method_name(method_len, '\0');
            std::vector<uint8_t> body(body_len);
            if ((service_len > 0 && !read_full(connection->fd, service_name.data(), service_len)) ||
                (method_len > 0 && !read_full(connection->fd, method_name.data(), method_len)) ||
                (body_len > 0 && !read_full(connection->fd, body.data(), body_len))) {
                break;
            }
            observability::observe_stage(
              "tcp_rpc_server", "request_frame_read",
              std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - request_frame_read_started_at).count(),
              0);

            auto* service = find_service(service_name);
            const auto* method = service ? service->GetDescriptor()->FindMethodByName(method_name) : nullptr;
            SPDK_DEBUGLOG(osd,
              "tcp-rpc request request_id=%lu service=%s method=%s body=%u\n",
              static_cast<unsigned long>(request_id),
              service_name.c_str(),
              method_name.c_str(),
              body_len);
            if (!method) {
                send_error(connection, request_id);
                continue;
            }

            auto request = std::unique_ptr<::google::protobuf::Message>(
              service->GetRequestPrototype(method).New());
            auto response = std::unique_ptr<::google::protobuf::Message>(
              service->GetResponsePrototype(method).New());
            const auto parse_started_at = std::chrono::steady_clock::now();
            const bool parsed = request->ParseFromArray(
              body.data(), static_cast<int>(body.size()));
            observability::observe_stage(
              "tcp_rpc_server", "request_parse",
              std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - parse_started_at).count(),
              parsed ? 0 : 1);
            if (!parsed) {
                send_error(connection, request_id);
                continue;
            }

            auto controller = std::make_shared<msg::tcp::rpc_controller>();
            char peer_address[INET_ADDRSTRLEN]{};
            sockaddr_in peer{};
            socklen_t peer_len = sizeof(peer);
            if (::getpeername(
                  connection->fd,
                  reinterpret_cast<sockaddr*>(&peer),
                  &peer_len) == 0 &&
                ::inet_ntop(AF_INET, &peer.sin_addr, peer_address, sizeof(peer_address))) {
                controller->attach_peer_address(peer_address);
            }

            auto* done = new response_closure(
              connection,
              request_id,
              std::move(request),
              std::move(response),
              controller);
            service->CallMethod(
              method,
              controller.get(),
              done->request(),
              done->response(),
              done);
        }

        connection->stop();
    }

    void send_error(const std::shared_ptr<connection_state>& connection, const uint64_t request_id) noexcept {
        const auto header = make_header(rpc_flag_response, request_id, 0, 0, 0, 1);
        std::string frame;
        frame.append(reinterpret_cast<const char*>(&header), sizeof(header));
        if (!connection->enqueue_response(std::move(frame))) {
            connection->running.store(false, std::memory_order_release);
        }
    }

    std::shared_ptr<options> _opts{};
    int _listen_fd{-1};
    uint16_t _port{0};
    std::atomic<bool> _running{false};
    std::thread _accept_thread{};
    mutable std::mutex _services_mutex{};
    std::vector<::google::protobuf::Service*> _services{};
    std::mutex _connections_mutex{};
    std::vector<std::shared_ptr<connection_state>> _connections{};
    std::vector<std::thread> _connection_threads{};
};

} // namespace msg::tcp
