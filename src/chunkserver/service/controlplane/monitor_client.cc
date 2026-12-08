// SPDX-License-Identifier: MulanPSL-2.0
#include "service/controlplane/monitor_client.h"

namespace monitor {
SPDK_LOG_REGISTER_COMPONENT(mon)

monitor_client::monitor_client(const std::vector<endpoint>& endpoints, size_t max_fail,
                               bool auto_reconnect, std::chrono::system_clock::duration log_period)
    : _cluster(endpoints, max_fail, log_period, auto_reconnect)
    , _owner(spdk_get_thread())
    , _poller(_owner) {}

void monitor_client::start() {
    _poller.register_poller([](void* arg) { return static_cast<monitor_client*>(arg)->poll(); },
                            this, 1000, "monitor_rpc");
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
    _queue.push_back(std::move(req));
}

void monitor_client::stop(std::function<void()> done) {
    _stopping = true;
    _on_stop = std::move(done);
    _cluster.request_stop();
    // Requests that have not completed are cancelled once by the owner.
    auto queue = std::move(_queue);
    for (auto& req : queue) {
        if (req.done) req.done(-ESHUTDOWN, nullptr);
    }
    if (_active && _active->done) {
        auto complete = std::move(_active->done);
        complete(-ESHUTDOWN, nullptr);
    }
}

int monitor_client::poll() {
    if (_stopping) {
        if (!_cluster.finished()) return SPDK_POLLER_IDLE;
        _poller.unregister_poller();
        auto done = std::move(_on_stop);
        if (done) done();
        return SPDK_POLLER_BUSY;
    }

    if (_active) {
        std::optional<result> outcome;
        {
            std::lock_guard lock(_result_mutex);
            outcome.swap(_result);
        }
        if (!outcome) return SPDK_POLLER_IDLE;
        auto req = std::exchange(_active, std::nullopt);
        if (_retry_enabled && outcome->status && (req->retry_mode == retry::idempotent ||
            (req->retry_mode == retry::unsent && outcome->status == -ENOTCONN))) {
            _queue.push_back(std::move(*req));
        } else if (req->done) {
            req->done(outcome->status, outcome->response.get());
        }
    }

    if (_stopping || _queue.empty()) return SPDK_POLLER_IDLE;
    _active.emplace(std::move(_queue.front()));
    _queue.pop_front();
    if (!_cluster.call_async(_active->payload, [this](int rc, std::shared_ptr<msg::Response> response) {
        std::lock_guard lock(_result_mutex);
        _result.emplace(result{rc, std::move(response)});
    })) {
        std::lock_guard lock(_result_mutex);
        _result.emplace(result{-EIO, {}});
    }
    return SPDK_POLLER_BUSY;
}
} // namespace monitor
