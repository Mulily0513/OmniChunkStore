// Copyright (c) 2026 OmniStore contributors. Licensed under Mulan PSL v2.
#include "runtime/memory/spdk_buffer.h"
#include "runtime/memory/buffer_pool.h"
#include <cstdio>
#include <array>

struct spdk_mempool {
    size_t capacity{};
    size_t available{};
    size_t index{};
};

namespace {
bool fail_reservation = true;
int frees = 0;
int get_calls[4]{};
int put_calls[4]{};
uint32_t current_core = 0;
size_t next_pool = 0;
std::array<spdk_mempool, 4> fake_pools{};
std::array<std::array<char, buffer_size>, 4> pages{};
}

// Only the SPDK allocation boundary is mocked. Compile the real pool wrapper
// to verify reservation errors and per-core ownership without SPDK hardware.
extern "C" {
uint32_t spdk_env_get_current_core() { return current_core; }
uint32_t spdk_env_get_core_count() { return 4; }
uint32_t spdk_env_get_socket_id(uint32_t core) { return core / 2; }
spdk_mempool* spdk_mempool_create(const char*, size_t count, size_t, size_t, int) {
    if (fail_reservation || next_pool >= fake_pools.size()) return nullptr;
    auto& pool = fake_pools[next_pool];
    pool.capacity = count;
    pool.available = count;
    pool.index = next_pool++;
    return &pool;
}
void spdk_mempool_free(spdk_mempool* pool) {
    if (pool >= fake_pools.data() && pool < fake_pools.data() + fake_pools.size()) ++frees;
}
size_t spdk_mempool_count(const spdk_mempool* pool) { return pool ? pool->available : 0; }
void* spdk_mempool_get(spdk_mempool* pool) {
    if (!pool || !pool->available) return nullptr;
    --pool->available;
    ++get_calls[pool->index];
    return pages[pool->index].data();
}
void spdk_mempool_put(spdk_mempool* pool, void* value) {
    if (pool && value == pages[pool->index].data()) {
        ++pool->available;
        ++put_calls[pool->index];
    }
}
void spdk_log(spdk_log_level, const char*, int, const char*, const char*, ...) {}
}

int main() {
    if (buffer_pool_init({0}) || buffer_pool() != nullptr) return 1;
    buffer_pool_fini();
    if (frees || get_calls[0] || put_calls[0]) return 1;

    fail_reservation = false;
    if (!buffer_pool_init({0}) || buffer_pool() != &fake_pools[0]) return 1;
    auto single = buffer_pool_get();
    if (single.get_buf() != pages[0].data() || single.size() != buffer_size || single.owner_core() != 0) return 1;
    if (buffer_pool_fini() || frees != 0) return 1; // Never free a pool with a live handle.
    buffer_pool_put(single);
    if (single.get_buf() != nullptr || !buffer_pool_fini()) return 1;
    if (frees != 1 || get_calls[0] != 1 || put_calls[0] != 1) return 1;

    next_pool = 1;
    if (!buffer_pool_init({1, 3})) return 1;
    current_core = 1;
    auto shard_one = buffer_pool_get();
    current_core = 3;
    auto shard_three = buffer_pool_get();
    if (buffer_pool() != &fake_pools[2] || shard_one.owner_core() != 1 || shard_three.owner_core() != 3)
        return 1;
    // Return each allocation from the opposite core. The owner encoded in the
    // handle routes it back to the correct Shard pool.
    buffer_pool_put(shard_one);
    current_core = 1;
    buffer_pool_put(shard_three);
    if (put_calls[1] != 1 || put_calls[2] != 1 || !buffer_pool_fini()) return 1;
    if (frees != 3) return 1;

    next_pool = 0;
    current_core = 0;
    get_calls[0] = 0;
    put_calls[0] = 0;
    if (!buffer_pool_init({0})) return 1;
    const auto full_capacity = fake_pools[0].capacity;
    fake_pools[0].available = 1;
    auto partial = make_buffer_list(2);
    if (partial.bytes() != 0 || !partial.to_iovec().empty() || fake_pools[0].available != 1 ||
        get_calls[0] != 1 || put_calls[0] != 1)
        return 1;
    fake_pools[0].available = full_capacity;
    if (!buffer_pool_fini()) return 1;
    if (frees != 4) return 1;

    std::puts("per-Shard buffer pool reservation, routing and cleanup passed");
    return 0;
}