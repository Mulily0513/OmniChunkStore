// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "transport/tcp/client.h"
#include "transport/generated/chunkserver.pb.h"
#include <cstdio>
#include <cstdlib>
#include <future>
#include <thread>

namespace {
void require(bool value, const char* message) {
    if (!value) { std::fprintf(stderr, "%s\n", message); std::exit(1); }
}

// Mirror the production Raft failure callback: removing a failed connection
// calls stop(), which drains pending requests. This must never run under a
// transport mutex. The old implementation deterministically deadlocks here.
struct stop_on_failure final : google::protobuf::Closure {
    msg::tcp::client::connection& connection;
    msg::rpc_controller& controller;
    std::atomic<unsigned>& count;
    stop_on_failure(msg::tcp::client::connection& conn, msg::rpc_controller& ctl,
                    std::atomic<unsigned>& completed)
      : connection(conn), controller(ctl), count(completed) {}
    void Run() override {
        require(controller.Failed(), "disconnect callback must report failure");
        connection.stop();
        count.fetch_add(1, std::memory_order_release);
    }
};

void test_failure_reentry(bool pending) {
    int sockets[2];
    require(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0, "socketpair failed");
    auto connection = std::make_shared<msg::tcp::client::connection>(sockets[0], "test");
    if (!pending) connection->stop();
    msg::rpc_controller controller;
    osd::read_request request;
    osd::read_reply response;
    request.set_object_name("failure-reentry");
    std::atomic<unsigned> count{0};
    stop_on_failure done(*connection, controller, count);
    osd::rpc_service_osd_Stub stub(connection.get());
    stub.process_read(&controller, &request, &response, &done);
    if (pending) {
        ::shutdown(sockets[1], SHUT_RDWR);
        ::close(sockets[1]);
    }
    if (pending) connection->poll();
    require(count.load(std::memory_order_acquire) == 1, "missing/duplicate failure callback");
    connection->stop();
    if (!pending) ::close(sockets[1]);
}
void test_external_payload() {
    int sockets[2];
    require(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0, "socketpair failed");
    const int send_buffer = 4096;
    require(::setsockopt(sockets[0], SOL_SOCKET, SO_SNDBUF, &send_buffer, sizeof(send_buffer)) == 0,
            "set send buffer failed");
    auto connection = std::make_shared<msg::tcp::client::connection>(
      sockets[0], "external payload");

    auto storage = std::make_shared<const std::string>(256 * 1024, 'x');
    msg::rpc_controller controller;
    osd::write_request request;
    request.set_object_name("external");
    osd::write_reply response;
    require(controller.attach_request_bytes(request, osd::write_request::kDataFieldNumber,
              std::shared_ptr<const char>(storage, storage->data()), storage->size()),
            "could not attach external payload");

    struct completion final : google::protobuf::Closure {
        std::promise<void> done;
        void Run() override { done.set_value(); }
    } completion;
    auto completed = completion.done.get_future();
    osd::rpc_service_osd_Stub stub(connection.get());
    stub.process_write(&controller, &request, &response, &completion);
    storage.reset();

    auto peer = std::async(std::launch::async, [&] {
        msg::tcp::rpc_frame_header header;
        uint64_t id{};
        uint32_t service_size{}, method_size{}, body_size{};
        require(msg::tcp::read_full(sockets[1], &header, sizeof(header)) &&
                msg::tcp::decode_header(header, nullptr, &id, &service_size, &method_size, &body_size, nullptr),
                "invalid external payload frame header");
        std::string frame(service_size + method_size + body_size, '\0');
        require(msg::tcp::read_full(sockets[1], frame.data(), frame.size()), "truncated external payload");
        osd::write_request decoded;
        require(decoded.ParseFromArray(frame.data() + service_size + method_size, body_size) &&
                decoded.object_name() == "external" &&
                decoded.data() == std::string(256 * 1024, 'x'), "external payload changed on the wire");
        require(request.data().empty(), "external payload was copied into the request");

        const auto reply = msg::tcp::make_header(msg::tcp::rpc_flag_response, id, 0, 0, 0);
        const auto* bytes = reinterpret_cast<const char*>(&reply);
        require(msg::tcp::write_full(sockets[1], bytes, 1), "first reply byte failed");
        require(msg::tcp::write_full(sockets[1], bytes + 1, sizeof(reply) - 1), "remaining reply failed");
    });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (completed.wait_for(std::chrono::seconds(0)) != std::future_status::ready &&
           std::chrono::steady_clock::now() < deadline)
        if (!connection->poll()) std::this_thread::yield();
    require(completed.wait_for(std::chrono::seconds(3)) == std::future_status::ready &&
            !controller.Failed(), "external request did not complete");
    connection->stop();
    ::close(sockets[1]);
}
void test_timeout_and_late_reply() {
    int sockets[2];
    require(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0, "socketpair failed");
    msg::tcp::client::options opts;
    opts.max_in_flight = 1;
    opts.rpc_timeout = std::chrono::milliseconds{50};
    auto connection = std::make_shared<msg::tcp::client::connection>(sockets[0], "timeout", opts);
    osd::rpc_service_osd_Stub stub(connection.get());
    osd::read_request request;
    osd::read_reply reply;
    struct counter final : google::protobuf::Closure {
        void Run() override { ++calls; }
        unsigned calls{};
    } timed_out, rejected, accepted;
    msg::rpc_controller expired, full, ok;
    stub.process_read(&expired, &request, &reply, &timed_out);
    stub.process_read(&full, &request, &reply, &rejected);
    require(rejected.calls == 1 && full.Failed(), "in-flight limit did not reject excess request");
    require(full.failure() == msg::rpc_controller::failure_kind::not_sent,
      "admission rejection was not classified as unsent");

    auto read_request = [&](uint64_t expected) {
        msg::tcp::rpc_frame_header header{};
        require(msg::tcp::read_full(sockets[1], &header, sizeof(header)), "missing request header");
        uint64_t id{};
        uint32_t service{}, method{}, body{};
        require(msg::tcp::decode_header(header, nullptr, &id, &service, &method, &body, nullptr) &&
                id == expected, "unexpected request id");
        std::string bytes(service + method + body, '\0');
        require(msg::tcp::read_full(sockets[1], bytes.data(), bytes.size()), "missing request body");
    };
    auto send_reply = [&](uint64_t id) {
        const auto header = msg::tcp::make_header(msg::tcp::rpc_flag_response, id, 0, 0, 0);
        require(msg::tcp::write_full(sockets[1], &header, sizeof(header)), "reply failed");
        connection->poll();
    };

    connection->poll();
    read_request(1);
    std::this_thread::sleep_for(std::chrono::milliseconds{55});
    connection->poll();
    require(timed_out.calls == 1 && expired.Failed(), "RPC did not time out once");
    require(expired.failure() == msg::rpc_controller::failure_kind::unknown,
      "submitted request timeout was not classified as unknown");
    stub.process_read(&ok, &request, &reply, &accepted);
    connection->poll();
    read_request(2);
    send_reply(1);
    require(timed_out.calls == 1 && accepted.calls == 0, "late reply completed another call");
    send_reply(2);
    require(accepted.calls == 1 && !ok.Failed(), "connection did not recover after timeout");
    connection->stop();
    ::close(sockets[1]);
}

void test_poll_and_cancel_connection(const char* host) {
    const auto listener = ::socket(AF_INET, SOCK_STREAM, 0);
    require(listener >= 0, "create listener failed");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    require(::bind(listener, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0 &&
            ::listen(listener, 8) == 0, "start listener failed");
    socklen_t address_size = sizeof(address);
    require(::getsockname(listener, reinterpret_cast<sockaddr*>(&address), &address_size) == 0,
            "read listener address failed");
    const auto port = ntohs(address.sin_port);

    auto client = std::make_shared<msg::tcp::client>("poll connect", std::make_shared<msg::tcp::client::options>());
    client->start();
    int completed = 0;
    client->emplace_connection(host, port, [&](bool ok, auto connection) {
        require(ok && connection && !connection->is_terminated(), "loopback dial failed");
        ++completed;
    });
    require(completed == 0, "connect must return before the poller publishes a channel");
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{2};
    while (!completed && std::chrono::steady_clock::now() < deadline) {
        if (!client->poll_connections()) std::this_thread::yield();
    }
    require(completed == 1, "poller must publish the connected channel once");

    int cancelled = 0;
    client->emplace_connection(host, port, [&](bool ok, auto connection) {
        require(!ok && !connection, "stop must not publish a pending dial");
        ++cancelled;
    });
    require(cancelled == 0, "dial must still be pending before stop");
    client->stop([&] { require(cancelled == 1, "stop completion must follow cancellation"); });
    require(!client->poll_connections() && completed == 1 && cancelled == 1,
            "no late or duplicate connect completion after stop");
    ::close(listener);
}
} // namespace

// Only the metrics hooks are stubbed; connection, poller path, generated
// Protobuf service and Unix stream sockets are the production implementation.
namespace observability {
void observe_stage(const char*, const char*, uint64_t, int) noexcept {}
}

int main() {
    // Bound a regression to a failure rather than hanging the whole unit suite.
    ::alarm(15);
    test_timeout_and_late_reply();
    test_poll_and_cancel_connection("127.0.0.1");
    test_poll_and_cancel_connection("localhost");
    test_external_payload();
    test_failure_reentry(false);
    for (unsigned i = 0; i < 100; ++i) test_failure_reentry(true);
    ::alarm(0);
    std::puts("TCP client external payload and failure callback reentry regressions passed");
}
