// Copyright (c) 2026 OmniStore contributors. Licensed under Mulan PSL v2.
#include "runtime/memory/dma_buffer_pool.h"

#include <spdk/env.h>

#include <cstdlib>
#include <cstring>
#include <thread>
#include <latch>
#include <vector>

namespace {
bool test_shared_replica_payload() {
    runtime::memory::dma_buffer_pool pool({.block_size = 4096, .block_count = 1,
                                          .name = "replica_payload"});
    if (!pool.init()) return false;
    auto application = pool.allocate(4096, true);
    if (!application) return false;
    application.data()[0] = 'P';
    const auto* address = application.data();
    auto first = application;
    auto second = application;
    auto third = application;
    auto late_device_access = third;
    if (first.data() != address || second.data() != address || third.data() != address ||
        late_device_access.data() != address || pool.stats().blocks_in_use != 1) return false;

    first = {};
    second = {};
    application = {};
    if (pool.allocate(1) || third.data()[0] != 'P') return false;
    auto retry = third;
    third = {};
    if (pool.allocate(1) || retry.data() != address) return false;
    retry = {};
    if (pool.allocate(1) || late_device_access.data()[0] != 'P') return false;
    late_device_access = {};
    auto recycled = pool.allocate(4096, true);
    if (!recycled || recycled.data() != address || recycled.data()[0] != 0) return false;
    pool.close();
    if (pool.drained() || pool.allocate(1)) return false;
    recycled = {};
    return pool.drained();
}
}

struct spdk_mempool {
    size_t element_size{};
    std::vector<void*> allocated;
    std::vector<void*> available;
};

namespace {
bool fail_dma_allocation = false;
bool fail_mempool_creation = false;
size_t dma_frees = 0;
size_t mempool_frees = 0;
}

extern "C" {
void* spdk_malloc(size_t size, size_t align, uint64_t*, int, uint32_t) {
    if (fail_dma_allocation) return nullptr;
    void* result = nullptr;
    if (posix_memalign(&result, align, size) != 0) return nullptr;
    return result;
}
void spdk_free(void* value) {
    if (!value) return;
    ++dma_frees;
    std::free(value);
}
spdk_mempool* spdk_mempool_create(const char*, size_t count, size_t element_size, size_t, int) {
    if (fail_mempool_creation) return nullptr;
    auto* result = new spdk_mempool;
    result->element_size = element_size;
    for (size_t i = 0; i < count; ++i) {
        auto* item = ::operator new(element_size);
        result->allocated.push_back(item);
        result->available.push_back(item);
    }
    return result;
}
void spdk_mempool_free(spdk_mempool* pool) {
    if (!pool) return;
    ++mempool_frees;
    for (auto* item : pool->allocated) ::operator delete(item);
    delete pool;
}
void* spdk_mempool_get(spdk_mempool* pool) {
    if (!pool || pool->available.empty()) return nullptr;
    auto* result = pool->available.back();
    pool->available.pop_back();
    return result;
}
void spdk_mempool_put(spdk_mempool* pool, void* value) {
    if (pool && value) pool->available.push_back(value);
}
size_t spdk_mempool_count(const spdk_mempool* pool) {
    return pool ? pool->available.size() : 0;
}
}

int main() {
    using runtime::memory::dma_buffer_pool;

    runtime::memory::dma_buffer empty;
    if (empty || empty.data() || empty.capacity() != 0 || empty.owner_shard() != UINT32_MAX) return 1;

    dma_buffer_pool pool({.owner_shard = 3, .numa_node = 1, .block_size = 4096,
                          .block_count = 2, .alignment = 4096, .name = "unit_dma_pool"});
    fail_dma_allocation = true;
    if (pool.init() || pool.initialized() || dma_frees != 0) return 1;
    fail_dma_allocation = false;
    fail_mempool_creation = true;
    if (pool.init() || pool.initialized() || dma_frees != 1) return 1;
    fail_mempool_creation = false;
    if (!pool.init() || !pool.initialized()) return 1;
    const auto initial = pool.stats();
    if (initial.capacity_bytes != 8192 || initial.used_bytes != 0 || initial.blocks_in_use != 0) return 1;

    if (pool.allocate(4097)) return 1;
    auto first = pool.allocate(1, true);
    if (!first || first.size() != 1 || first.capacity() != 4096 ||
        first.owner_shard() != 3 || first.numa_node() != 1 ||
        reinterpret_cast<uintptr_t>(first.data()) % 4096 != 0 || first.data()[0] != 0) return 1;
    auto first_view = first.view(0, 1);
    if (!first_view || first_view->data() != first.data() || first_view->size() != 1) return 1;
    if (first.view(1, 1) || first.view(SIZE_MAX, 2)) return 1;
    auto slice = runtime::memory::buffer_view(first.data(), first.size()).subview(0, 1);
    if (!slice || slice->subview(2, 0)) return 1;
    if (!first.set_size(4096) || first.set_size(4097)) return 1;

    auto shared = first;
    auto second = pool.allocate(4096);
    if (!second || pool.allocate(1)) return 1;
    auto used = pool.stats();
    if (used.blocks_in_use != 2 || used.used_bytes != 8192 || used.allocations_failed < 2 || used.leased_payload_bytes != 4097) return 1;

    auto moved = std::move(first);
    if (first || !moved || moved.data() != shared.data()) return 1;
    moved = {};
    if (pool.stats().blocks_in_use != 2) return 1;

    // Last-reference release from another thread returns the original slot.
    std::thread releaser([buffer = std::move(shared)]() mutable { buffer = {}; });
    releaser.join();
    if (pool.stats().blocks_in_use != 1) return 1;
    auto reused = pool.allocate(64);
    if (!reused || pool.stats().blocks_in_use != 2) return 1;
    second = {};
    reused = {};
    if (pool.stats().blocks_in_use != 0 || pool.stats().peak_used_bytes != 8192 || pool.stats().leased_payload_bytes != 0) return 1;

    {
        constexpr size_t max_chunk = 4 * 1024 * 1024;
        dma_buffer_pool large({.owner_shard = 0, .numa_node = 0,
                               .block_size = max_chunk + 4096, .block_count = 1,
                               .alignment = 4096, .name = "large_boundary"});
        if (!large.init() || large.allocate(0) || large.allocate(max_chunk + 4097)) return 1;
        for (size_t size : {size_t{1}, size_t{4095}, size_t{4096}, size_t{4097},
                            size_t{65536}, size_t{1048576}, max_chunk}) {
            auto buffer = large.allocate(size);
            if (!buffer || buffer.size() != size || buffer.capacity() != max_chunk + 4096 ||
                !buffer.view(size - 1, 1) || buffer.view(size, 1)) return 1;
        }
        if (large.stats().blocks_in_use != 0) return 1;
    }

    {
        auto storage = pool.allocate(512);
        if (!storage) return 1;
        std::latch start(1);
        auto complete_network = [&start](runtime::memory::dma_buffer lease) {
            start.wait();
            lease = {};
        };
        std::thread network_a(complete_network, storage);
        std::thread network_b(complete_network, storage);
        start.count_down();
        network_a.join();
        network_b.join();
        if (pool.stats().blocks_in_use != 1 || pool.stats().leased_payload_bytes != 512) return 1;
        storage = {};
        if (pool.stats().blocks_in_use || pool.stats().leased_payload_bytes) return 1;
    }

    size_t frees_before_orphan = dma_frees;
    runtime::memory::dma_buffer orphan;
    {
        auto delayed_pool = std::make_unique<dma_buffer_pool>(dma_buffer_pool::config{
            .owner_shard = 5, .numa_node = 0, .block_size = 4096,
            .block_count = 1, .alignment = 4096, .name = "delayed_dma_pool"});
        if (!delayed_pool->init()) return 1;
        orphan = delayed_pool->allocate(32);
        delayed_pool->close();
        if (!orphan || delayed_pool->allocate(1) || delayed_pool->stats().blocks_in_use != 1) return 1;
        delayed_pool.reset();
        if (dma_frees != frees_before_orphan) return 1;
    }
    orphan = {};
    if (dma_frees != frees_before_orphan + 1) return 1;

    if (!test_shared_replica_payload()) {
        std::fputs("shared replica DMA payload was not retained until final device completion\n", stderr);
        return 1;
    }
    std::puts("bounded DMA pool ownership, alignment, exhaustion, reuse and cross-thread release passed");
    return 0;
}