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

#include "transport/generated/monitor.grpc.pb.h"
#include "runtime/simple_poller.h"
#include "runtime/time_check.h"

#include <spdk/log.h>
#include <grpcpp/create_channel.h>

#include <chrono>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace monitor {
inline constexpr uint16_t default_port = 3333;

class monitor_client : public std::enable_shared_from_this<monitor_client> {
public:
    struct endpoint {
        std::string host;
        uint16_t port{};
    };

    class cluster {
    private:
        struct count_endpoint {
            endpoint ep{};
            size_t fail_count{0};
            std::shared_ptr<::grpc::Channel> channel;
        };

    public:

        using call_callback = std::function<void(int, std::shared_ptr<msg::Response>)>;

        cluster(const std::vector<endpoint>& eps, size_t max_fail,
                std::chrono::system_clock::duration period, bool auto_reconnect = true);
        ~cluster() noexcept;
        cluster(const cluster&) = delete;
        cluster& operator=(const cluster&) = delete;

        bool call_async(const msg::Request&, call_callback) noexcept;
        bool request_reconnect() noexcept;
        void request_stop(bool cancel_active = false) noexcept;
        bool finished() const noexcept { return _stopping && !_active && !_probe_pending && _queue.empty(); }
        bool poll();

    private:
        struct rpc_call {
            msg::Request request;
            call_callback callback;
        };
        struct active_rpc {
            ::grpc::ClientContext context;
            std::shared_ptr<msg::Response> response = std::make_shared<msg::Response>();
            ::grpc::Status status;
            std::unique_ptr<::grpc::ClientAsyncResponseReader<msg::Response>> reader;
        };

        bool connect();
        void complete(int, std::shared_ptr<msg::Response> = {});

        std::vector<count_endpoint> _eps;
        size_t _max_fail;
        bool _auto_reconnect;
        utils::time_check _log_time_check;
        size_t _next_ep{};
        size_t _probed{};
        count_endpoint* _current_ep{};
        std::chrono::system_clock::time_point _probe_deadline{};
        bool _probe_pending{};
        std::unique_ptr<msg::MonitorService::Stub> _stub;
        ::grpc::CompletionQueue _cq;
        std::deque<rpc_call> _queue;
        std::unique_ptr<active_rpc> _active;
        bool _reconnect_requested{};
        bool _stopping{};
    };

    using completion = std::function<void(int, const msg::Response*)>;
    enum class retry { never, unsent, idempotent };

    monitor_client(const std::vector<endpoint>&, size_t max_fail, bool auto_reconnect,
                   std::chrono::system_clock::duration);
    void start();
    // Completion runs on the owner thread. Failed admission completes on the caller.
    void submit(msg::Request, completion, retry = retry::never);
    void stop(std::function<void()> done);
    void cancel_retries() { _retry_enabled = false; }

private:
    struct request {
        msg::Request payload;
        completion done;
        retry retry_mode{retry::never};
    };
    struct result {
        int status{};
        std::shared_ptr<msg::Response> response;
    };

    void enqueue(request);
    int poll();

    cluster _cluster;
    spdk_thread* _owner;
    utils::simple_poller _poller;
    std::deque<request> _queue;
    std::optional<request> _active;
    std::optional<result> _result;
    bool _stopping{};
    bool _retry_enabled{true};
    std::function<void()> _on_stop;
};
} // namespace monitor
