// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "runtime/memory/spdk_buffer.h"
#include "runtime/memory/buffer_pool.h"
#include <cstdio>

namespace {
bool fail_reservation = true;
int frees = 0;
int get_calls = 0;
int put_calls = 0;
char page[buffer_size];
auto* fake_pool = reinterpret_cast<spdk_mempool*>(uintptr_t{0x1000});
}

// Only the SPDK allocation boundary is mocked. Compile the real pool wrapper
// so a failed reservation cannot silently be reported as a successful startup.
extern "C" {
uint32_t spdk_env_get_current_core() { return 0; }
uint32_t spdk_env_get_core_count() { return 1; }
uint32_t spdk_env_get_socket_id(uint32_t) { return 0; }
spdk_mempool* spdk_mempool_create(const char*, size_t, size_t, size_t, int) {
    return fail_reservation ? nullptr : fake_pool;
}
void spdk_mempool_free(spdk_mempool* pool) {
    if (pool == fake_pool) ++frees;
}
size_t spdk_mempool_count(const spdk_mempool*) { return buffer_pool_size; }
void* spdk_mempool_get(spdk_mempool* pool) {
    if (pool != fake_pool) return nullptr;
    ++get_calls;
    return page;
}
void spdk_mempool_put(spdk_mempool* pool, void* value) {
    if (pool == fake_pool && value == page) ++put_calls;
}
void spdk_log(spdk_log_level, const char*, int, const char*, const char*, ...) {}
}

int main() {
    if (buffer_pool_init() || buffer_pool() != nullptr) return 1;
    buffer_pool_fini();
    if (frees || get_calls || put_calls) return 1;
    fail_reservation = false;
    if (!buffer_pool_init() || buffer_pool() != fake_pool) return 1;
    auto buffer = buffer_pool_get();
    if (buffer.get_buf() != page || buffer.size() != buffer_size) return 1;
    buffer_pool_put(buffer);
    buffer_pool_fini();
    buffer_pool_fini();
    if (buffer_pool() != nullptr || frees != 1 || get_calls != 1 || put_calls != 1) return 1;
    std::puts("buffer pool reservation failure/retry/cleanup passed");
    return 0;
}
