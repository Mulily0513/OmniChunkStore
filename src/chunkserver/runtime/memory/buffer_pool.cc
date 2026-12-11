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

#include "buffer_pool.h"
#include "spdk_buffer.h"
#include "runtime/itos.h"

#include <spdk/log.h>

#include <algorithm>
#include <string>

namespace {
std::vector<spdk_mempool*> pools_by_core;
std::vector<size_t> capacities_by_core;

spdk_mempool* find_pool(uint32_t core) noexcept {
    return core < pools_by_core.size() ? pools_by_core[core] : nullptr;
}

void discard_pools() noexcept {
    for (auto* pool : pools_by_core) {
        if (pool) spdk_mempool_free(pool);
    }
    pools_by_core.clear();
    capacities_by_core.clear();
}
}

struct spdk_mempool* buffer_pool() {
    return find_pool(spdk_env_get_current_core());
}

bool buffer_pool_init(const std::vector<uint32_t>& cores) {
    if (!pools_by_core.empty() || cores.empty()) return false;

    try {
        const size_t base_capacity = buffer_pool_size / cores.size();
        const size_t remainder = buffer_pool_size % cores.size();
        const auto max_core = *std::max_element(cores.begin(), cores.end());
        pools_by_core.resize(static_cast<size_t>(max_core) + 1, nullptr);
        capacities_by_core.resize(static_cast<size_t>(max_core) + 1, 0);

        for (size_t shard = 0; shard < cores.size(); ++shard) {
            const auto core = cores[shard];
            if (find_pool(core)) {
                discard_pools();
                return false;
            }
            const size_t capacity = base_capacity + (shard < remainder ? 1 : 0);
            const int socket = spdk_env_get_socket_id(core);
            const auto name = "small_dma_pool_" + itos(core);
            auto* pool = spdk_mempool_create(name.c_str(), capacity, buffer_size, 0, socket);
            if (!pool) {
                SPDK_ERRLOG("create buffer pool core:%u socket:%d capacity:%zu failed\n", core, socket, capacity);
                discard_pools();
                return false;
            }
            pools_by_core[core] = pool;
            capacities_by_core[core] = capacity;
            SPDK_NOTICELOG("create buffer pool core:%u socket:%d capacity:%zu\n", core, socket, capacity);
        }
        return true;
    } catch (...) {
        discard_pools();
        return false;
    }
}

bool buffer_pool_init() {
    return buffer_pool_init({spdk_env_get_current_core()});
}

bool buffer_pool_fini() {
    bool drained = true;
    for (size_t core = 0; core < pools_by_core.size(); ++core) {
        auto* pool = pools_by_core[core];
        if (!pool) continue;
        const auto available = spdk_mempool_count(pool);
        if (available != capacities_by_core[core]) {
            SPDK_ERRLOG("buffer pool core:%zu has %zu/%zu available; retaining it to avoid use-after-free\n",
                        core, available, capacities_by_core[core]);
            drained = false;
            continue;
        }
        spdk_mempool_free(pool);
        pools_by_core[core] = nullptr;
    }
    if (drained) {
        pools_by_core.clear();
        capacities_by_core.clear();
    }
    return drained;
}

spdk_buffer buffer_pool_get() {
    const auto core = spdk_env_get_current_core();
    auto* pool = find_pool(core);
    if (!pool) return {};
    auto* data = static_cast<char*>(spdk_mempool_get(pool));
    return data ? spdk_buffer(data, buffer_size, core) : spdk_buffer{};
}

void buffer_pool_put(spdk_buffer& sbuf) {
    auto* data = sbuf.get_buf();
    const auto core = sbuf.owner_core();
    auto* pool = core == UINT32_MAX ? nullptr : find_pool(core);
    if (!data || !pool) return;
    spdk_mempool_put(pool, data);
    sbuf.clear();
}