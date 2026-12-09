// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "transport/tcp/server.h"
#include "transport/generated/chunkserver.pb.h"

#include <condition_variable>
#include <thread>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <string_view>

namespace {
std::atomic<unsigned> serializations{0};

void require(bool value, const char* message) {
    if (!value) { std::fputs(message, stderr); std::fputc('\n', stderr); std::exit(1); }
}

struct pending_read {
    google::protobuf::RpcController* controller;
    const osd::read_request* request;
    osd::read_reply* response;
    google::protobuf::Closure* done;
};

class service final : public osd::rpc_service_osd {
public:
    void process_read(google::protobuf::RpcController* controller,
                      const osd::read_request* request, osd::read_reply* response,
                      google::protobuf::Closure* done) override {
        std::lock_guard<std::mutex> lock(mutex);
        require(reads.emplace(request->object_name(), pending_read{
            controller, request, response, done}).second, "duplicate test request");
        ready.notify_all();
    }

    pending_read take(const std::string& name) {
        std::unique_lock<std::mutex> lock(mutex);
        require(ready.wait_for(lock, std::chrono::seconds(5), [&] { return reads.contains(name); }),
                "service did not receive the request");
        auto value = reads.at(name);
        reads.erase(name);
        require(value.request->object_name() == name && value.request->length() == 4 * 1024 * 1024,
                "request lifetime/content changed before completion");
        return value;
    }

private:
    std::mutex mutex;
    std::condition_variable ready;
    std::map<std::string, pending_read> reads;
};

int connect_client(uint16_t port) {
    const auto fd = ::socket(AF_INET, SOCK_STREAM, 0);
    require(fd >= 0, "socket failed");
    timeval timeout{5, 0};
    require(::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0,
            "receive timeout failed");
    require(::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == 0,
            "send timeout failed");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    require(::inet_pton(AF_INET, "127.0.0.1", &address.sin_addr) == 1, "invalid test address");
    require(::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0,
            "connect failed");
    return fd;
}

void send_frame(int fd, uint64_t id, const std::string& method, const std::string& body) {
    const std::string service_name = "osd.rpc_service_osd";
    const auto header = msg::tcp::make_header(0, id, service_name.size(), method.size(), body.size());
    require(msg::tcp::write_full(fd, &header, sizeof(header)) &&
            msg::tcp::write_full(fd, service_name.data(), service_name.size()) &&
            msg::tcp::write_full(fd, method.data(), method.size()) &&
            msg::tcp::write_full(fd, body.data(), body.size()), "request write failed");
}

void send_read(int fd, uint64_t id, const std::string& name) {
    osd::read_request request;
    request.set_pool_id(1);
    request.set_pg_id(2);
    request.set_object_name(name);
    request.set_length(4 * 1024 * 1024);
    send_frame(fd, id, "process_read", request.SerializeAsString());
}

std::string read_frame(uint64_t id, const std::string& name) {
    osd::read_request request;
    request.set_pool_id(1);
    request.set_pg_id(2);
    request.set_object_name(name);
    request.set_length(4 * 1024 * 1024);
    const std::string service_name = "osd.rpc_service_osd";
    const std::string method = "process_read";
    const auto body = request.SerializeAsString();
    const auto header = msg::tcp::make_header(0, id, service_name.size(), method.size(), body.size());
    std::string frame(reinterpret_cast<const char*>(&header), sizeof(header));
    return frame + service_name + method + body;
}

void complete(pending_read value, const std::string& data, int state = 0, bool failed = false) {
    value.response->set_state(state);
    value.response->set_data(data);
    if (failed) value.controller->SetFailed("injected transport failure");
    value.done->Run();
    // Request/response/controller are owned by the server; do not use after Done.
}

std::atomic<unsigned> buffers_released{0};
void complete_external(pending_read value, const std::string& data, bool failed = false) {
    auto owner = std::shared_ptr<const std::string>(new std::string(data), [](const std::string* p) {
        ++buffers_released; delete p;
    });
    auto* controller = dynamic_cast<msg::rpc_controller*>(value.controller);
    require(controller && controller->attach_response_bytes(*value.response,
        osd::read_reply::kDataFieldNumber,
        std::shared_ptr<const char>(owner, owner->data()), owner->size()), "external handoff failed");
    owner.reset();
    if (failed) value.controller->SetFailed("injected external transport failure");
    value.done->Run();
}

void receive_frame(int fd, uint64_t id, const osd::read_reply* expected) {
    msg::tcp::rpc_frame_header header{};
    require(msg::tcp::read_full(fd, &header, sizeof(header)), "response header read failed");
    const auto body = expected ? expected->SerializeAsString() : std::string{};
    const auto expected_header = msg::tcp::make_header(msg::tcp::rpc_flag_response,
        id, 0, 0, body.size(), expected ? 0 : 1);
    require(std::memcmp(&header, &expected_header, sizeof(header)) == 0,
            "wire header/status/request ID changed");
    std::string actual(body.size(), '\0');
    require(msg::tcp::read_full(fd, actual.data(), actual.size()), "response body read failed");
    require(actual == body, "native Protobuf bytes changed/truncated/aliased");
}
} // namespace

// Only the metrics hooks are stubbed: the server, sockets, wire
// header and generated Protobuf service/messages below are production code.
namespace observability {
void observe_stage(const char*, const char*, uint64_t, int) noexcept {}
void observe_object_stage(const char* operation, const char* stage, uint64_t, uint64_t, int) noexcept {
    if (std::string_view(operation) == "tcp_rpc_server" && std::string_view(stage) == "response_serialize") {
        ++serializations;
    }
}
} // namespace observability

int main() {
    auto options = std::make_shared<msg::tcp::server::options>();
    options->bind_address = "127.0.0.1";
    msg::tcp::server server(options);
    service handler;
    server.add_service(&handler);
    server.create_listener(0);
    server.start_polled();
    std::jthread poller([&](std::stop_token stop) {
        while (!stop.stop_requested()) {
            if (!server.poll()) std::this_thread::yield();
        }
    });
    const auto fd = connect_client(server.listen_port());

    std::string large(4 * 1024 * 1024, '\0');
    for (size_t i = 0; i < large.size(); ++i) large[i] = static_cast<char>(i * 29 + 7);
    send_read(fd, 100, "empty");
    send_read(fd, 101, "large");
    send_read(fd, 102, "business-error");
    auto empty = handler.take("empty");
    auto big = handler.take("large");
    auto error = handler.take("business-error");
    complete(big, large);
    complete(empty, "");
    complete(error, "", -EILSEQ);
    osd::read_reply expected;
    expected.set_data(large);
    receive_frame(fd, 101, &expected);
    expected.Clear();
    receive_frame(fd, 100, &expected);
    expected.set_state(-EILSEQ);
    receive_frame(fd, 102, &expected);

    send_frame(fd, 103, "does-not-exist", "");
    receive_frame(fd, 103, nullptr);
    send_frame(fd, 104, "process_read", std::string(1, static_cast<char>(0x80)));
    receive_frame(fd, 104, nullptr);
    send_read(fd, 105, "controller-error");
    complete(handler.take("controller-error"), large, 0, true);
    receive_frame(fd, 105, nullptr);

    send_read(fd, 106, "oversized");
    // Exactly max payload exceeds the wire body limit due to the bytes tag/length.
    complete(handler.take("oversized"), std::string(msg::tcp::rpc_max_body_len, 'x'));
    receive_frame(fd, 106, nullptr);

    // A valid request still works after all rejected responses.
    send_read(fd, 107, "after-errors");
    complete(handler.take("after-errors"), std::string("binary\0tail", 11));
    expected.Clear();
    expected.set_data(std::string("binary\0tail", 11));
    receive_frame(fd, 107, &expected);
    send_read(fd, 115, "external");
    complete_external(handler.take("external"), large);
    expected.set_data(large);
    receive_frame(fd, 115, &expected);
    send_read(fd, 116, "external-error");
    complete_external(handler.take("external-error"), large, true);
    receive_frame(fd, 116, nullptr);
    send_read(fd, 117, "external-oversize");
    complete_external(handler.take("external-oversize"), std::string(msg::tcp::rpc_max_body_len, 'z'));
    receive_frame(fd, 117, nullptr);
    require(serializations.load() >= 6, "serialization observations missing");

    // TCP may deliver multiple frames together or split anywhere, including
    // within the header/name/Protobuf bytes. Request ownership must outlive
    // the temporary wire buffer and completion may be out of order.
    const auto batch = read_frame(110, "coalesced-a") + read_frame(111, "coalesced-b");
    require(msg::tcp::write_full(fd, batch.data(), batch.size()), "coalesced write failed");
    auto batch_a = handler.take("coalesced-a");
    auto batch_b = handler.take("coalesced-b");
    complete(batch_b, "b");
    complete(batch_a, "a");
    expected.Clear();
    expected.set_data("b");
    receive_frame(fd, 111, &expected);
    expected.set_data("a");
    receive_frame(fd, 110, &expected);
    const auto fragmented = read_frame(112, std::string("fragmented\0name", 15));
    for (const auto& byte : fragmented) {
        require(msg::tcp::write_full(fd, &byte, 1), "fragmented write failed");
    }
    complete(handler.take(std::string("fragmented\0name", 15)), "fragmented-ok");
    expected.set_data("fragmented-ok");
    receive_frame(fd, 112, &expected);

    const auto truncated_fd = connect_client(server.listen_port());
    const auto truncated = read_frame(113, "truncated");
    require(msg::tcp::write_full(truncated_fd, truncated.data(), truncated.size() - 1),
            "truncated write failed");
    ::shutdown(truncated_fd, SHUT_WR);
    msg::tcp::rpc_frame_header rejected{};
    require(!msg::tcp::read_full(truncated_fd, &rejected, sizeof(rejected)),
            "truncated frame was accepted");
    ::close(truncated_fd);

    const auto oversized_fd = connect_client(server.listen_port());
    const auto oversized = msg::tcp::make_header(0, 114, 0, 0, msg::tcp::rpc_max_body_len + 1);
    require(msg::tcp::write_full(oversized_fd, &oversized, sizeof(oversized)),
            "oversized header write failed");
    require(!msg::tcp::read_full(oversized_fd, &rejected, sizeof(rejected)),
            "oversized frame was accepted");
    ::close(oversized_fd);

    // Keep one writer blocked on a slow peer with further responses queued.
    const auto slow_fd = connect_client(server.listen_port());
    int small_receive_buffer = 4096;
    require(::setsockopt(slow_fd, SOL_SOCKET, SO_RCVBUF, &small_receive_buffer,
                        sizeof(small_receive_buffer)) == 0, "receive buffer setup failed");
    for (unsigned i = 0; i < 3; ++i) {
        const auto name = "slow-" + std::to_string(i);
        send_read(slow_fd, 200 + i, name);
        complete_external(handler.take(name), large);
    }
    msg::tcp::rpc_frame_header slow_header{};
    require(msg::tcp::read_full(slow_fd, &slow_header, sizeof(slow_header)),
            "slow writer did not start sending");

    send_read(fd, 108, "late-completion");
    auto late = handler.take("late-completion");
    ::shutdown(fd, SHUT_RDWR);
    ::close(fd);
    poller.request_stop();
    poller.join();
    bool stopped = false;
    server.begin_drain(std::chrono::milliseconds{0}, [&] { stopped = true; });
    server.poll();
    require(!stopped, "drain finished with a late service callback");
    require(!server.drained(), "server reported drain while a service callback was pending");
    ::close(slow_fd);
    // Completion after disconnect/stop must release both messages without
    // accessing the service worker, a dead socket or a destroyed controller.
    complete_external(late, large);
    server.poll();
    require(stopped && server.drained(), "server did not drain after the last service callback");
    require(buffers_released.load() == 7, "external buffers leaked or released twice on completion/stop/error");
    msg::tcp::server graceful(options);
    graceful.add_service(&handler);
    graceful.create_listener(0);
    graceful.start_polled();
    const auto graceful_fd = connect_client(graceful.listen_port());
    std::jthread graceful_poller([&](std::stop_token stop) {
        while (!stop.stop_requested()) graceful.poll();
    });
    send_read(graceful_fd, 300, "drain-reply");
    auto reply = handler.take("drain-reply");
    graceful_poller.request_stop();
    graceful_poller.join();
    bool finished = false;
    graceful.begin_drain(std::chrono::seconds{1}, [&] { finished = true; });
    graceful.poll();
    require(!finished, "drain finished before service completion");
    complete(reply, "drained");
    const auto drain_limit = std::chrono::steady_clock::now() + std::chrono::seconds{2};
    while (!finished && std::chrono::steady_clock::now() < drain_limit) graceful.poll();
    require(finished, "graceful shutdown did not finish");
    expected.Clear();
    expected.set_data("drained");
    receive_frame(graceful_fd, 300, &expected);
    ::close(graceful_fd);
    std::puts("TCP response ownership/wire/error/disconnect regression passed");
}
