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

#include "runtime/units.h"

#include <spdk/env.h>

#include <cstdint>
#include <vector>

/**
 * Legacy fixed-size buffers for LogStore/KV record serialization. The total
 * OSD budget stays 512 MiB, split evenly across data Shards.
 */
static constexpr uint32_t buffer_memory = 512_MB;
static constexpr uint32_t buffer_size = 4_KB;
static constexpr uint32_t buffer_pool_size = buffer_memory / buffer_size;

class spdk_buffer;

struct spdk_mempool* buffer_pool();

// Initializes one independently owned pool per supplied SPDK core. cache_size
// is disabled so cross-thread release returns directly to the owning pool.
bool buffer_pool_init(const std::vector<uint32_t>& cores);
// Single-core compatibility entry used by standalone unit tests.
bool buffer_pool_init();

// Returns false and leaves non-empty pools allocated rather than freeing memory
// that may still be referenced by an asynchronous operation.
bool buffer_pool_fini();

spdk_buffer buffer_pool_get();
void buffer_pool_put(spdk_buffer& sbuf);