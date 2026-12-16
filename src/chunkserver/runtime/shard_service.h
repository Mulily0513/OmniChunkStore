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

#include "runtime/core_sharded.h"

#include <spdk/util.h>
#include <cassert>
#include <vector>
#include <tuple>
#include <memory>


template <typename Service>
class sharded {
public:
    // Prepare on the coordinator before dispatching owner-shard starts.
    void prepare(uint32_t count) {
        assert(_instances.empty());
        _instances.resize(count);
    }

    // Construct only after the owner-shard task has been accepted and entered.
    template <typename... Args>
    Service& start_shard(uint32_t shard, Args&&... args) {
        assert(shard < _instances.size() && !_instances[shard]);
        auto* instance = new Service(std::forward<Args>(args)...);
        _instances[shard] = instance;
        return *instance;
    }

    // Call after all accepted work and owner-shard service shutdown callbacks
    // have drained. The Service destructor must not require the owner thread.
    void stop() {
        uint32_t count = _instances.size();
        for (uint32_t shard = 0; shard < count; shard++){
            delete _instances[shard];
            _instances[shard] = nullptr;
        }
        _instances.clear();
    }

    Service& local() noexcept {
        uint32_t shard = core_sharded::get_core_sharded().this_shard_id();
        return *_instances[shard];
    }

    // 一个线程不安全的方法，试图访问其他核使用的对象。
    // 初始化时会有这种需求：0核修改数据，其他核使用，但用户要保证0核修改的时候，其他核不会同时访问
    Service& on_shard(uint32_t shard) noexcept {
        return *_instances[shard];
    }

    bool shard_is_started(uint32_t shard) noexcept {
        if(_instances.size() <= shard)
            return false;
        if(_instances[shard])
            return true;
        return false;
    }

    size_t size() { return _instances.size(); }

protected:
    std::vector<Service*> _instances;
};
