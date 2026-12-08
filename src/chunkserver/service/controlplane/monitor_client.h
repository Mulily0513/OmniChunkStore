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

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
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

        cluster(
          const std::vector<endpoint>& eps,
          const size_t max_fail,
          const std::chrono::system_clock::duration dur,
          const bool auto_reconnect = true)
          : _auto_reconnect{auto_reconnect}, _max_fail{max_fail}, _log_time_check{dur} {
            for (auto& ep : eps) {
                _eps.emplace_back(ep, 0);
            }
            _eps.shrink_to_fit();
            _rpc_thread = std::thread{&cluster::run_rpc_worker, this};
        }

        ~cluster() noexcept {
            stop();
        }

    public:

        using call_callback = std::function<void(int, std::shared_ptr<msg::Response>)>;

        cluster(const cluster&) = delete;
        cluster& operator=(const cluster&) = delete;

        void connect() {
            _stub.reset();
            _channel.reset();
            _current_ep = nullptr;

            if (_eps.empty()) {
                return;
            }

            for (size_t i = 0; i < _eps.size(); ++i) {
                auto& ep = _eps[(_next_ep + i) % _eps.size()];
                if (ep.ep.host.empty() || ep.ep.port == 0) {
                    ++ep.fail_count;
                    continue;
                }

                auto target = ep.ep.host + ":" + std::to_string(ep.ep.port);
                // Keep the resolver/subchannel alive across failed probes.
                // Recreating a lazy channel every 250ms can cancel DNS and
                // backoff progress forever after a network interruption.
                if (!ep.channel) {
                    ep.channel = ::grpc::CreateChannel(target, ::grpc::InsecureChannelCredentials());
                } else {
                    ::grpc::experimental::ChannelResetConnectionBackoff(ep.channel.get());
                }
                _channel = ep.channel;
                // CreateChannel is lazy and does not prove that this endpoint
                // is reachable.  Monitors that are not the elected leader do
                // not expose the service in the current deployment, so mark
                // the endpoint usable only after a short connectivity probe.
                if (!_channel->WaitForConnected(
                      std::chrono::system_clock::now() + std::chrono::milliseconds(250))) {
                    ++ep.fail_count;
                    _channel.reset();
                    continue;
                }
                _stub = msg::MonitorService::NewStub(_channel);
                ep.fail_count = 0;
                _current_ep = &ep;
                _next_ep = (_next_ep + i + 1) % _eps.size();
                SPDK_INFOLOG(mon, "Created gRPC channel to monitor %s\n", target.c_str());
                break;
            }

            if (not _stub) {
                if (_log_time_check.check_and_update()) {
                    SPDK_ERRLOG("ERROR: Connect to monitor cluster fail\n");
                }
            }
        }

        bool call_async(const msg::Request& request, call_callback callback) noexcept {
            try {
                {
                    std::lock_guard<std::mutex> lock{_rpc_mutex};
                    if (_stopping) {
                        return false;
                    }
                    _rpc_queue.push_back(rpc_call{request, std::move(callback)});
                }
                _rpc_cv.notify_one();
                return true;
            } catch (...) {
                return false;
            }
        }

        bool request_reconnect() noexcept {
            {
                std::lock_guard<std::mutex> lock{_rpc_mutex};
                if (_stopping) {
                    return false;
                }
                if (_reconnect_requested) {
                    return false;
                }
                _reconnect_requested = true;
            }
            _rpc_cv.notify_one();
            return true;
        }

        void request_stop() noexcept {
            {
                std::lock_guard<std::mutex> lock{_rpc_mutex};
                if (_stopping) {
                    return;
                }
                _stopping = true;
            }
            _rpc_cv.notify_one();
        }

        bool finished() const noexcept { return _finished.load(std::memory_order_acquire); }

        void stop() noexcept {
            request_stop();
            if (_rpc_thread.joinable()) {
                SPDK_NOTICELOG("monitor rpc worker stopping\n");
                _rpc_thread.join();
            }
            _stub.reset();
            _channel.reset();
        }

        void inc_fail() noexcept {
            if (not _current_ep) {
                if (_auto_reconnect) {
                    connect();
                }
                return;
            }
            ++_current_ep->fail_count;

            if (_current_ep->fail_count >= _max_fail) {
                if (_log_time_check.check_and_update()) {
                    SPDK_NOTICELOG(
                      "Current connection to monitor(%s:%u) has exceed max fail count(%lu)\n",
                      _current_ep->ep.host.c_str(), _current_ep->ep.port, _max_fail);
                }
                if (_auto_reconnect) {
                    connect();
                }
            }
        }

        int call(const msg::Request& request, std::shared_ptr<msg::Response>& response) noexcept {
            if (not _stub) {
                connect();
                if (not _stub) {
                    return -ENOTCONN;
                }
            }

            try {
                ::grpc::ClientContext context;
                context.set_deadline(
                  std::chrono::system_clock::now() + std::chrono::seconds(2));
                auto response_value = std::make_shared<msg::Response>();
                auto status = _stub->Handle(&context, request, response_value.get());
                if (!status.ok()) {
                    inc_fail();
                    return -EIO;
                }
                response = std::move(response_value);
                return 0;
            } catch (...) {
                inc_fail();
                return -EIO;
            }
        }

    private:

        struct rpc_call {
            msg::Request request;
            call_callback callback;
        };

        void run_rpc_worker() noexcept {
            SPDK_NOTICELOG("monitor rpc worker started\n");
            while (true) {
                std::optional<rpc_call> call_request;
                bool reconnect = false;
                {
                    std::unique_lock<std::mutex> lock{_rpc_mutex};
                    _rpc_cv.wait(lock, [this] {
                        return _stopping || _reconnect_requested || not _rpc_queue.empty();
                    });
                    if (_stopping) {
                        auto cancelled = std::move(_rpc_queue);
                        lock.unlock();
                        for (auto& pending : cancelled) {
                            try {
                                pending.callback(-ESHUTDOWN, nullptr);
                            } catch (...) {}
                        }
                        SPDK_NOTICELOG("monitor rpc worker stopped\n");
                        _finished.store(true, std::memory_order_release);
                        return;
                    }
                    reconnect = _reconnect_requested;
                    _reconnect_requested = false;
                    if (not reconnect && not _rpc_queue.empty()) {
                        call_request = std::move(_rpc_queue.front());
                        _rpc_queue.pop_front();
                    }
                }

                if (reconnect) {
                    connect();
                    continue;
                }
                if (not call_request) {
                    continue;
                }

                std::shared_ptr<msg::Response> response;
                const auto started_at = std::chrono::steady_clock::now();
                const auto result = call(call_request->request, response);
                const auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - started_at).count();
                if (elapsed_us >= 100'000) {
                    SPDK_WARNLOG(
                      "slow monitor rpc case %d result %d elapsed_us %ld\n",
                      static_cast<int>(call_request->request.union_case()),
                      result,
                      elapsed_us);
                }
                try {
                    call_request->callback(result, std::move(response));
                } catch (...) {
                    // A completion callback must not terminate the RPC worker.
                }
            }
        }

        bool _auto_reconnect{true};
        std::vector<count_endpoint> _eps{};
        const size_t _max_fail{};
        count_endpoint* _current_ep{nullptr};
        size_t _next_ep{0};
        std::shared_ptr<::grpc::Channel> _channel{};
        std::unique_ptr<msg::MonitorService::Stub> _stub{};
        utils::time_check _log_time_check;
        std::mutex _rpc_mutex;
        std::condition_variable _rpc_cv;
        std::deque<rpc_call> _rpc_queue;
        std::thread _rpc_thread;
        bool _reconnect_requested{false};
        bool _stopping{false};
        std::atomic<bool> _finished{false};
    };

    using completion = std::function<void(int, const msg::Response*)>;
    enum class retry { never, unsent, idempotent };

    monitor_client(const std::vector<endpoint>&, size_t max_fail, bool auto_reconnect,
                   std::chrono::system_clock::duration);
    ~monitor_client() { _cluster.stop(); }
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
    std::mutex _result_mutex;
    std::optional<result> _result;
    bool _stopping{};
    bool _retry_enabled{true};
    std::function<void()> _on_stop;
};
} // namespace monitor
