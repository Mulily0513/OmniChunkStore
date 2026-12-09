// SPDX-License-Identifier: MulanPSL-2.0
#include "service/controlplane/monitor_client.h"

namespace monitor {
SPDK_LOG_REGISTER_COMPONENT(mon)

monitor_client::cluster::cluster(const std::vector<endpoint>& eps, size_t max_fail,
                                 std::chrono::system_clock::duration period, bool auto_reconnect)
    : _max_fail(max_fail), _auto_reconnect(auto_reconnect), _log_time_check(period) {
    for (const auto& ep : eps)
        _eps.emplace_back(ep, 0);
}

monitor_client::cluster::~cluster() noexcept {
    if (_active)
        _active->context.TryCancel();
    _cq.Shutdown();
    void* tag;
    bool ok;
    while (_cq.Next(&tag, &ok)) {}
}

bool monitor_client::cluster::call_async(msg::Request request, call_callback callback) noexcept {
    if (_stopping)
        return false;
    try {
        _queue.push_back({std::move(request), std::move(callback)});
        return true;
    } catch (...) {
        return false;
    }
}

bool monitor_client::cluster::request_reconnect() noexcept {
    if (_stopping || _reconnect_requested)
        return false;
    _reconnect_requested = true;
    return true;
}

void monitor_client::cluster::request_stop(bool cancel_active) noexcept {
    _stopping = true;
    _cancel_active = cancel_active;
    if (cancel_active && _active)
        _active->context.TryCancel();
}

void monitor_client::cluster::complete(int rc, std::shared_ptr<msg::Response> response) {
    auto call = std::move(_queue.front());
    _queue.pop_front();
    call.callback(rc, std::move(response), std::move(call.request));
}

bool monitor_client::cluster::connect() {
    if (_probed == _eps.size())
        return false;
    auto& candidate = _eps[_next_ep];
    if (_probe_deadline == std::chrono::system_clock::time_point{}) {
        if (!candidate.ep.host.empty() && candidate.ep.port) {
            if (!candidate.channel) {
                candidate.channel = ::grpc::CreateChannel(
                    candidate.ep.host + ":" + std::to_string(candidate.ep.port),
                    ::grpc::InsecureChannelCredentials());
            } else {
                ::grpc::experimental::ChannelResetConnectionBackoff(candidate.channel.get());
            }
            _probe_deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(250);
        }
    }
    if (_probe_pending) {
        void* tag;
        bool ok;
        if (_cq.AsyncNext(&tag, &ok, std::chrono::system_clock::now()) != ::grpc::CompletionQueue::GOT_EVENT)
            return false;
        _probe_pending = false;
    }
    const auto state = candidate.channel ? candidate.channel->GetState(true) : GRPC_CHANNEL_SHUTDOWN;
    if (state == GRPC_CHANNEL_READY) {
        _stub = msg::MonitorService::NewStub(candidate.channel);
        _current_ep = &candidate;
        _next_ep = (_next_ep + 1) % _eps.size();
        _probe_deadline = {};
        _probed = 0;
        return true;
    }
    if (std::chrono::system_clock::now() >= _probe_deadline) {
        _probe_deadline = {};
        _next_ep = (_next_ep + 1) % _eps.size();
        ++_probed;
    }
    else {
        candidate.channel->NotifyOnStateChange(state, _probe_deadline, &_cq, &_probe_pending);
        _probe_pending = true;
    }
    return false;
}

bool monitor_client::cluster::poll() {
    if (_active) {
        void* tag;
        bool ok;
        if (_cq.AsyncNext(&tag, &ok, std::chrono::system_clock::now()) != ::grpc::CompletionQueue::GOT_EVENT)
            return false;
        auto call = std::move(_active);
        if (_stopping && _cancel_active) {
            complete(-ESHUTDOWN);
            return true;
        }
        const bool success = ok && tag == call.get() && call->status.ok();
        if (success) {
            _current_ep->fail_count = 0;
        } else if (++_current_ep->fail_count >= _max_fail && _auto_reconnect) {
            _reconnect_requested = true;
        }
        complete(success ? 0 : -EIO, success ? std::move(call->response) : nullptr);
        return true;
    }
    if (_queue.empty())
        return false;
    if (_stopping) {
        if (_probe_pending) {
            void* tag;
            bool ok;
            if (_cq.AsyncNext(&tag, &ok, std::chrono::system_clock::now()) != ::grpc::CompletionQueue::GOT_EVENT)
                return false;
            _probe_pending = false;
        }
        complete(-ESHUTDOWN);
        return true;
    }
    if (!_probe_pending && std::exchange(_reconnect_requested, false)) {
        _stub.reset();
        _probe_deadline = {};
        _probed = 0;
    }
    if (!_stub && !connect()) {
        if (_probed != _eps.size())
            return false;
        if (_log_time_check.check_and_update())
            SPDK_WARNLOG("No reachable Monitor endpoint\n");
        _probed = 0;
        complete(-ENOTCONN);
        return true;
    }
    _active = std::make_unique<active_rpc>();
    _active->context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
    _active->reader = _stub->AsyncHandle(&_active->context, _queue.front().request, &_cq);
    _active->reader->Finish(_active->response.get(), &_active->status, _active.get());
    return true;
}

monitor_client::monitor_client(const std::vector<endpoint>& endpoints, size_t max_fail,
                               bool auto_reconnect, std::chrono::system_clock::duration log_period)
    : _cluster(endpoints, max_fail, log_period, auto_reconnect)
    , _owner(spdk_get_thread())
    , _monitor_rpc_poller(_owner) {}

void monitor_client::start() {
    const auto monitor_rpc_poller = [](void* arg) { return static_cast<monitor_client*>(arg)->poll(); };
    _monitor_rpc_poller.register_poller(monitor_rpc_poller, this, 1000, "monitor_rpc_poller");
}

void monitor_client::submit(msg::Request payload, completion done, retry retry_mode) {
    request req{std::move(payload), std::move(done), retry_mode};
    if (spdk_get_thread() == _owner) return enqueue(std::move(req));

    struct delivery {
        std::shared_ptr<monitor_client> client;
        request req;
    };
    auto pending = std::make_unique<delivery>(delivery{shared_from_this(), std::move(req)});
    const int rc = spdk_thread_send_msg(_owner, [](void* arg) {
        std::unique_ptr<delivery> pending(static_cast<delivery*>(arg));
        pending->client->enqueue(std::move(pending->req));
    }, pending.get());
    if (!rc) {
        pending.release();
    } else if (pending->req.done) {
        pending->req.done(rc, nullptr);
    }
}

void monitor_client::enqueue(request req) {
    if (_stopping) {
        if (req.done) req.done(-ESHUTDOWN, nullptr);
        return;
    }
    if (!_cluster.call_async(std::move(req.payload),
          [this, done = req.done, mode = req.retry_mode](int rc, auto response, auto payload) mutable {
        if (!_stopping && _retry_enabled && rc &&
            (mode == retry::idempotent || (mode == retry::unsent && rc == -ENOTCONN))) {
            enqueue({std::move(payload), std::move(done), mode});
        } else if (done) {
            done(rc, response.get());
        }
    }) && req.done) {
        req.done(-EIO, nullptr);
    }
}

void monitor_client::stop(std::function<void()> done) {
    _stopping = true;
    _on_stop = std::move(done);
    _cluster.request_stop(true);
}

int monitor_client::poll() {
    constexpr unsigned stop_budget = 16;
    bool progressed = _cluster.poll();
    if (_stopping) {
        for (unsigned i = 1; i < stop_budget && progressed && !_cluster.finished(); ++i)
            progressed = _cluster.poll();
        if (_cluster.finished()) {
            _monitor_rpc_poller.unregister_poller();
            auto done = std::move(_on_stop);
            if (done) done();
            return SPDK_POLLER_BUSY;
        }
    }
    return progressed ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;
}
} // namespace monitor
