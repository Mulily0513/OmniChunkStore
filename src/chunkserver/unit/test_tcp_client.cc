// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "transport/tcp/client.h"
#include "transport/generated/chunkserver.pb.h"
#include <cstdio>
#include <cstdlib>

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
    auto connection = std::make_shared<msg::tcp::client::connection>(sockets[0], "test", nullptr);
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
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (count.load(std::memory_order_acquire) == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    require(count.load(std::memory_order_acquire) == 1, "missing/duplicate failure callback");
    connection->stop();
    if (!pending) ::close(sockets[1]);
}
} // namespace

// Only environment/metrics hooks are stubbed; connection, locks, generated
// Protobuf service and Unix stream sockets are the production implementation.
extern "C" void spdk_unaffinitize_thread(void) {}
extern "C" int spdk_thread_send_msg(const spdk_thread*, spdk_msg_fn, void*) { std::abort(); }
extern "C" void spdk_log(spdk_log_level, const char*, int, const char*, const char*, ...) {}
namespace observability {
void observe_stage(const char*, const char*, uint64_t, int) noexcept {}
}

int main() {
    // Bound a regression to a failure rather than hanging the whole unit suite.
    ::alarm(15);
    test_failure_reentry(false);
    for (unsigned i = 0; i < 100; ++i) test_failure_reentry(true);
    ::alarm(0);
    std::puts("TCP client stopped/pending failure callback reentry regression passed");
}
