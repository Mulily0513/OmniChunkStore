// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include <map>
#include <mutex>
#include <utility>

namespace observability {

// Family::Add constructs a metric even for an existing label set. Bind once
// and retain the library-owned handle. Keys own their strings; transparent
// lookup accepts string_view tuples without allocating on every observation.
// The owning Registry must outlive this instance. No metric is removed while
// observations are running. This is not a metrics implementation or data cache.
template <typename Key, typename Metric>
class metric_handles {
public:
    template <typename View, typename Bind>
    Metric& get(const View& key, Bind&& bind) {
        std::lock_guard lock(_mutex);
        auto it = _handles.find(key);
        if (it == _handles.end()) {
            auto& metric = std::forward<Bind>(bind)();
            it = _handles.emplace(key, &metric).first;
        }
        return *it->second;
    }
private:
    std::mutex _mutex;
    std::map<Key, Metric*, std::less<>> _handles;
};
} // namespace observability
