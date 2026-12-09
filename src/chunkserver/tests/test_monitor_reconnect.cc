// Copyright (c) 2026 OmniStore contributors.
// OmniStore is licensed under Mulan PSL v2.

#include "service/controlplane/monitor_client.h"

#include <grpcpp/server_builder.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <thread>

namespace {
class MonitorService final : public msg::MonitorService::Service {
public:
    std::atomic<bool> fail_next{false};
    std::atomic<bool> hold{false};
    std::atomic<bool> entered{false};

    grpc::Status Handle(grpc::ServerContext*, const msg::Request*, msg::Response*) override {
        entered.store(true);
        while (hold.load()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if (fail_next.exchange(false)) {
            return {grpc::StatusCode::UNAVAILABLE, "injected transport failure"};
        }
        return grpc::Status::OK;
    }
};

void require(bool condition, const char* message) {
    if (!condition) {
        std::fprintf(stderr, "%s\n", message);
        // A deadlocked RPC worker cannot be joined. Exit without unwinding
        // local objects so this regression fails promptly instead of hanging.
        std::exit(EXIT_FAILURE);
    }
}

void drain_until(monitor::monitor_client::cluster& client, std::future<int>& result) {
    for (int i = 0; i < 5000 && result.wait_for(std::chrono::seconds(0)) != std::future_status::ready; ++i) {
        client.poll();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

int invoke(monitor::monitor_client::cluster& client) {
    auto completion = std::make_shared<std::promise<int>>();
    auto future = completion->get_future();
    require(client.call_async(msg::Request{},
      [completion](int result, std::shared_ptr<msg::Response>, msg::Request) {
          completion->set_value(result);
      }), "failed to enqueue Monitor request");
    drain_until(client, future);
    require(future.wait_for(std::chrono::seconds(0)) == std::future_status::ready,
      "Monitor RPC worker deadlocked during reconnect");
    return future.get();
}
} // namespace

int main() {
    MonitorService service;
    grpc::ServerBuilder builder;
    int port = 0;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&service);
    auto server = builder.BuildAndStart();
    require(server != nullptr && port > 0, "failed to start test Monitor");

    {
        monitor::monitor_client::cluster client(
          {{"127.0.0.1", static_cast<uint16_t>(port)}}, 1, std::chrono::seconds(1));
        require(invoke(client) == 0, "initial Monitor RPC failed");
        for (int attempt = 0; attempt < 3; ++attempt) {
            service.fail_next.store(true);
            require(invoke(client) != 0, "injected failure was acknowledged as success");
            require(invoke(client) == 0, "Monitor RPC did not recover after reconnect");
        }
        require(client.request_reconnect(), "explicit reconnect was not queued");
        require(invoke(client) == 0, "explicit reconnect blocked subsequent RPC");
    }
    server->Shutdown();
    server->Wait();
    server.reset();
    {
        monitor::monitor_client::cluster client(
          {{"127.0.0.1", static_cast<uint16_t>(port)}}, 1, std::chrono::seconds(1));
        require(invoke(client) != 0, "offline Monitor acknowledged a request");
        grpc::ServerBuilder restart;
        restart.AddListeningPort("127.0.0.1:" + std::to_string(port),
          grpc::InsecureServerCredentials());
        restart.RegisterService(&service);
        server = restart.BuildAndStart();
        require(server != nullptr, "failed to restart test Monitor");
        bool recovered = false;
        for (int attempt = 0; attempt < 5 && !recovered; ++attempt) {
            recovered = invoke(client) == 0;
        }
        require(recovered, "cached channel did not recover after Monitor returned");
    }
    {
        grpc::ServerBuilder live;
        int live_port{};
        live.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &live_port);
        MonitorService alternate;
        live.RegisterService(&alternate);
        auto secondary = live.BuildAndStart();
        require(secondary && live_port > 0, "failed to start alternate Monitor");
        server->Shutdown();
        server->Wait();

        monitor::monitor_client::cluster client({
          {"127.0.0.1", static_cast<uint16_t>(port)},
          {"127.0.0.1", static_cast<uint16_t>(live_port)}}, 1, std::chrono::seconds(1));
        require(invoke(client) == 0 && alternate.entered.load(), "did not fail over to the second endpoint");

        alternate.entered.store(false);
        alternate.hold.store(true);
        auto active = std::make_shared<std::promise<int>>();
        auto queued = std::make_shared<std::promise<int>>();
        auto active_result = active->get_future();
        auto queued_result = queued->get_future();
        require(client.call_async({}, [active](int rc, auto, auto) { active->set_value(rc); }),
                "failed to submit active RPC");
        for (int i = 0; i < 1000 && !alternate.entered.load(); ++i) {
            client.poll();
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        require(alternate.entered.load(), "active RPC never reached Monitor");
        require(client.call_async({}, [queued](int rc, auto, auto) { queued->set_value(rc); }),
                "failed to queue RPC for cancellation");
        client.request_stop();
        alternate.hold.store(false);
        drain_until(client, active_result);
        drain_until(client, queued_result);
        require(active_result.wait_for(std::chrono::seconds(5)) == std::future_status::ready &&
                active_result.get() == 0, "worker lost completion for active RPC");
        require(queued_result.wait_for(std::chrono::seconds(5)) == std::future_status::ready &&
                queued_result.get() == -ESHUTDOWN, "worker did not complete cancelled RPC");
        alternate.entered.store(false);
        alternate.hold.store(true);
        monitor::monitor_client::cluster cancelled_client(
          {{"127.0.0.1", static_cast<uint16_t>(live_port)}}, 1, std::chrono::seconds(1));
        unsigned completions = 0;
        require(cancelled_client.call_async({}, [&](int rc, auto, auto) {
            require(rc != 0, "cancelled RPC reported success");
            ++completions;
        }), "failed to enqueue RPC for active cancellation");
        const auto entered_until = std::chrono::steady_clock::now() + std::chrono::seconds{1};
        while (!alternate.entered.load() && std::chrono::steady_clock::now() < entered_until) {
            cancelled_client.poll();
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
        require(alternate.entered.load(), "held RPC never reached Monitor");
        cancelled_client.request_stop(true);
        const auto cancel_until = std::chrono::steady_clock::now() + std::chrono::milliseconds{500};
        while (!cancelled_client.finished() && std::chrono::steady_clock::now() < cancel_until) {
            cancelled_client.poll();
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
        require(cancelled_client.finished() && completions == 1, "active cancellation did not drain CQ promptly");
        alternate.hold.store(false);
        secondary->Shutdown();
    }
    std::puts("Monitor reconnect regression passed");
    return 0;
}
