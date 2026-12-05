// Copyright (c) 2026 OmniStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include <functional>
#include <utility>
#include <vector>

namespace localstore {

// Single SPDK-thread owner. Call only after the caller's writes have completed.
// Flushes submitted to SPDK are immutable batches: late arrivals must wait for
// the next barrier, never inherit durability from an already-submitted flush.
class flush_batcher {
public:
    using completion = std::function<void(int)>;
    using submit = std::function<void(completion)>;
    using schedule = std::function<void(std::function<void()>)>;

    explicit flush_batcher(submit flush,
                           schedule defer = [](auto run) { run(); })
      : _submit(std::move(flush)), _schedule(std::move(defer)) {}
    flush_batcher(const flush_batcher&) = delete;
    flush_batcher& operator=(const flush_batcher&) = delete;

    void flush(completion done) {
        _pending.emplace_back(std::move(done));
        request_start();
    }

private:
    void request_start() {
        if (_scheduled || _inflight || _completing || _pending.empty()) {
            return;
        }
        _scheduled = true;
        // Group writes whose completion callbacks run in the same SPDK poll.
        // The batch is sealed only when its physical flush is submitted.
        _schedule([this]() {
            _scheduled = false;
            start();
        });
    }

    void start() {
        if (_inflight || _completing || _pending.empty()) {
            return;
        }
        auto batch = std::move(_pending);
        _pending.clear();
        _inflight = true;
        _submit([this, batch = std::move(batch)](int result) mutable {
            _inflight = false;
            // A completion may issue the next write/flush phase. Accumulate
            // those requests without starting a flush inside this callback.
            _completing = true;
            for (auto& done : batch) {
                done(result);
            }
            _completing = false;
            request_start();
        });
    }

    submit _submit;
    schedule _schedule;
    std::vector<completion> _pending;
    bool _scheduled{false};
    bool _inflight{false};
    bool _completing{false};
};
} // namespace localstore
