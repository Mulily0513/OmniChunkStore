// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "transport/tcp/client.h"
#include "transport/generated/chunkserver.pb.h"
#include <cstdio>
#include <cstdlib>
#include <future>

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

void test_failure_reentry(bool pending, bool use_executor = false) {
    int sockets[2];
    require(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0, "socketpair failed");
    using queued_task = std::pair<msg::tcp::execution::task, void*>;
    std::promise<queued_task> completion;
    auto queued = completion.get_future();
    msg::tcp::execution executor;
    if (use_executor) {
        executor.post_completion = [&completion](auto fn, void* arg) {
            completion.set_value({fn, arg});
            return 0;
        };
    }
    auto connection = std::make_shared<msg::tcp::client::connection>(
        sockets[0], "test", std::move(executor));
    if (pending) connection->start();
    else connection->stop();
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
    if (use_executor) {
        require(queued.wait_for(std::chrono::seconds(3)) == std::future_status::ready,
                "completion did not reach the executor");
        require(count.load(std::memory_order_acquire) == 0,
                "completion ran before the executor dispatched it");
        auto [run, arg] = queued.get();
        run(arg);
    }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (count.load(std::memory_order_acquire) == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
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
      sockets[0], "external payload", msg::tcp::execution{});
    connection->start();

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
    require(msg::tcp::write_full(sockets[1], &reply, sizeof(reply)), "reply failed");
    require(completed.wait_for(std::chrono::seconds(3)) == std::future_status::ready &&
            !controller.Failed(), "external request did not complete");
    connection->stop();
    ::close(sockets[1]);
}
} // namespace

// Only the metrics hooks are stubbed; connection, locks, generated
// Protobuf service and Unix stream sockets are the production implementation.
namespace observability {
void observe_stage(const char*, const char*, uint64_t, int) noexcept {}
}

int main() {
    // Bound a regression to a failure rather than hanging the whole unit suite.
    ::alarm(15);
    test_external_payload();
    test_failure_reentry(false);
    test_failure_reentry(true, true);
    for (unsigned i = 0; i < 100; ++i) test_failure_reentry(true);
    ::alarm(0);
    std::puts("TCP client external payload and failure callback reentry regressions passed");
}
