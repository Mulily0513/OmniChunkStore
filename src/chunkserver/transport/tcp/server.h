/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
#pragma once

#include "transport/rpc/rpc_controller.h"
#include "transport/tcp/protocol.h"
#include "transport/tcp/protobuf_frame.h"
#include "observability/metrics.h"

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <google/protobuf/service.h>

#include <boost/property_tree/ptree.hpp>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace msg::tcp {

class server {
public:
    struct options {
        std::string bind_address{"0.0.0.0"};
        uint16_t port{0};
        int listen_backlog{1024};

        static std::shared_ptr<options> make_options(const boost::property_tree::ptree& conf) {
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

    void start_polled() {
        const int flags = ::fcntl(_listen_fd, F_GETFL);
        if (flags < 0 || ::fcntl(_listen_fd, F_SETFL, flags | O_NONBLOCK) < 0)
            throw std::runtime_error{"failed to configure nonblocking TCP listener"};
        _running = true;
    }

    bool poll() {
        if (!_running) return false;
        bool busy = false;
        for (size_t i = 0; i < 16 && _listen_fd >= 0; ++i) {
            const int fd = ::accept4(_listen_fd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (fd < 0) break;
            int one = 1;
            ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
            _connections.push_back(std::make_shared<connection_state>(fd));
            busy = true;
        }

        const bool closing = static_cast<bool>(_on_drained);
        const bool deadline_reached = closing && std::chrono::steady_clock::now() >= _drain_deadline;
        const auto count = std::min(size_t{64}, _connections.size());
        for (size_t i = 0; i < count && !_connections.empty(); ++i) {
            if (_poll_index >= _connections.size()) _poll_index = 0;
            auto conn = _connections[_poll_index];
            if (conn->running.load(std::memory_order_acquire)) {
                // Count requests until their responses leave the socket, so a
                // slow peer cannot grow the response queue indefinitely.
                if (!closing && conn->pending < max_pending_requests) {
                    const auto state = conn->reader.receive(conn->fd);
                    if (state == request_reader::result::ready) {
                        ++conn->pending;
                        dispatch(conn, conn->reader);
                        conn->reader = {};
                    } else if (state == request_reader::result::closed) {
                        conn->stop();
                    }
                    busy |= state != request_reader::result::blocked;
                }
                if (!deadline_reached) busy |= conn->poll_write();
                if (closing && (deadline_reached || conn->pending == 0)) {
                    conn->stop();
                    busy = true;
                }
            }
            if (!conn->running.load(std::memory_order_acquire)) {
                conn->stop();
                _draining.emplace_back(conn);
                _connections[_poll_index] = std::move(_connections.back());
                _connections.pop_back();
            } else {
                ++_poll_index;
            }
        }
        std::erase_if(_draining, [](const auto& conn) { return conn.expired(); });
        if (closing && _connections.empty() && drained()) {
            _running = false;
            auto done = std::exchange(_on_drained, {});
            done();
            return true;
        }
        return busy;
    }

    // Keep the owner poller alive to flush dispatched replies. The deadline
    // bounds socket draining, but every service closure must still release.
    void begin_drain(std::chrono::milliseconds timeout, std::function<void()> done) {
        if (_listen_fd >= 0) ::close(std::exchange(_listen_fd, -1));
        _drain_deadline = std::chrono::steady_clock::now() + timeout;
        _on_drained = std::move(done);
    }

    void stop(std::function<void()> callback = {}) noexcept {
        _running = false;
        if (_listen_fd >= 0) ::close(_listen_fd);
        for (auto& connection : _connections) {
            _draining.emplace_back(connection);
            connection->stop();
        }
        _connections.clear();
        _listen_fd = -1;
        if (callback) {
            callback();
        }
    }

    bool drained() const noexcept {
        for (const auto& connection : _draining) {
            if (!connection.expired()) return false;
        }
        return true;
    }

    uint16_t listen_port() const noexcept { return _port; }

private:
    static constexpr size_t max_pending_requests = 64;

    struct request_reader {
        enum class result { progress, blocked, ready, closed };

        result receive(int fd) {
            constexpr size_t receive_budget = 64 * 1024;
            auto* data = _header_ready ? _payload.data() : reinterpret_cast<uint8_t*>(&_header);
            const auto size = _header_ready ? _payload.size() - 1 : sizeof(_header);
            const auto received = ::recv(fd, data + _offset, std::min(size - _offset, receive_budget), 0);
            if (received < 0) {
                if (errno == EINTR) return result::progress;
                if (errno == EAGAIN || errno == EWOULDBLOCK) return result::blocked;
                return result::closed;
            }
            if (received == 0) return result::closed;
            _offset += static_cast<size_t>(received);
            if (_offset != size) return result::progress;
            if (_header_ready) return result::ready;

            uint16_t flags{};
            uint32_t status{}, body_len{};
            if (!decode_header(_header, &flags, &request_id, &_service_len, &_method_len, &body_len, &status)
                || flags != 0 || status != 0)
                return result::closed;
            _payload.resize(static_cast<size_t>(_service_len) + _method_len + body_len + 1);
            _header_ready = true;
            _offset = 0;
            return _payload.size() == 1 ? result::ready : result::progress;
        }

        std::string service() const {
            return {reinterpret_cast<const char*>(_payload.data()), _service_len};
        }
        std::string method() const {
            return {reinterpret_cast<const char*>(_payload.data() + _service_len), _method_len};
        }
        const uint8_t* body() const { return _payload.data() + _service_len + _method_len; }
        int body_size() const { return static_cast<int>(_payload.size() - 1 - _service_len - _method_len); }

        uint64_t request_id{};
    private:
        rpc_frame_header _header{};
        bool _header_ready{};
        size_t _offset{};
        uint32_t _service_len{}, _method_len{};
        std::vector<uint8_t> _payload;
    };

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

        void stop() noexcept {
            running.store(false, std::memory_order_release);
            if (fd >= 0) {
                ::shutdown(fd, SHUT_RDWR);
                ::close(fd);
                fd = -1;
            }
            std::lock_guard lock(write_mutex);
            write_queue.clear();
            sending.reset();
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
            return true;
        }

        bool poll_write() {
            if (!running.load(std::memory_order_acquire)) return false;
            if (!sending) {
                std::lock_guard lock(write_mutex);
                if (write_queue.empty()) return false;
                sending.emplace(std::move(write_queue.front()));
                write_queue.pop_front();
                if (sending->segmented)
                    vectors = sending->segmented->buffers();
                else
                    vectors = {{sending->frame.data(), sending->frame.size()}};
                first_vector = 0;
                write_started_at = std::chrono::steady_clock::now();
                observability::observe_stage(
                  "tcp_rpc_server", "response_queue_wait",
                  std::chrono::duration_cast<std::chrono::microseconds>(
                    write_started_at - sending->queued_at).count(), 0);
            }
            const auto result = detail::send_buffers(vectors, first_vector, 64, [this](const msghdr& message) {
                return ::sendmsg(fd, &message, MSG_NOSIGNAL);
            }, detail::poll_send_budget);
            if (result == detail::send_result::failed || result == detail::send_result::done) {
                observability::observe_stage(
                  "tcp_rpc_server", "response_send",
                  std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - write_started_at).count(),
                  result == detail::send_result::failed ? 1 : 0);
                --pending;
                vectors.clear();
                sending.reset();
            }
            if (result == detail::send_result::failed) stop();
            return result != detail::send_result::blocked;
        }

        request_reader reader;
        std::optional<queued_response> sending;
        std::vector<iovec> vectors;
        size_t first_vector{};
        size_t pending{};
        std::chrono::steady_clock::time_point write_started_at{};

        int fd{-1};
        std::atomic<bool> running{true};
        std::mutex write_mutex{};
        std::deque<queued_response> write_queue{};
    };

    class response_closure final : public ::google::protobuf::Closure {
    public:
        response_closure(
          std::shared_ptr<connection_state> connection,
          const uint64_t request_id,
          std::unique_ptr<::google::protobuf::Message> request,
          std::unique_ptr<::google::protobuf::Message> response,
          std::shared_ptr<msg::rpc_controller> controller)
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
        std::shared_ptr<msg::rpc_controller> _controller{};
    };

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

    void dispatch(const std::shared_ptr<connection_state>& connection, const request_reader& reader) {
        const auto request_id = reader.request_id;
        auto service_name = reader.service();
        auto method_name = reader.method();

        auto* service = find_service(service_name);
        const auto* method = service ? service->GetDescriptor()->FindMethodByName(method_name) : nullptr;
        if (!method) {
            send_error(connection, request_id);
            return;
        }

        auto request = std::unique_ptr<::google::protobuf::Message>(
          service->GetRequestPrototype(method).New());
        auto response = std::unique_ptr<::google::protobuf::Message>(
          service->GetResponsePrototype(method).New());
        const auto parse_started_at = std::chrono::steady_clock::now();
        const bool parsed = request->ParseFromArray(
          reader.body(), reader.body_size());
        observability::observe_stage(
          "tcp_rpc_server", "request_parse",
          std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - parse_started_at).count(),
          parsed ? 0 : 1);
        if (!parsed) {
            send_error(connection, request_id);
            return;
        }

        auto controller = std::make_shared<msg::rpc_controller>();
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
    bool _running{false};
    std::function<void()> _on_drained;
    std::chrono::steady_clock::time_point _drain_deadline{};
    mutable std::mutex _services_mutex{};
    std::vector<::google::protobuf::Service*> _services{};
    std::vector<std::weak_ptr<connection_state>> _draining;
    std::vector<std::shared_ptr<connection_state>> _connections{};
    size_t _poll_index{};
};

} // namespace msg::tcp
