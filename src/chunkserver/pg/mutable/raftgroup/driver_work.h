// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include <cassert>
#include <cstddef>
#include <functional>
#include <utility>

namespace raft {

// Used only on the owning shard. A completion may submit dependent work
// before releasing its own slot, so drain cannot run between those stages.
class driver_work {
public:
    void begin() noexcept { ++_inflight; }

    void finish() {
        assert(_inflight > 0);
        if (--_inflight == 0 && _drained) {
            auto done = std::exchange(_drained, {});
            done();
        }
    }

    void drain(std::function<void()> done) {
        assert(!_drained);
        if (_inflight)
            _drained = std::move(done);
        else
            done();
    }

private:
    std::size_t _inflight = 0;
    std::function<void()> _drained;
};

} // namespace raft
