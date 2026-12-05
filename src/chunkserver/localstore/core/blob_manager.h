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
#include "runtime/shard_service.h"
#include "blob_types.h"
#include "blob_pool.h"

#include <spdk/blob_bdev.h>
#include <spdk/blob.h>

#include <vector>
#include <functional>
#include <map>

namespace localstore {
// Preserve the startup status values observed by callers of LocalStore.
inline constexpr int blobstore_not_empty = -155;
inline constexpr int blobstore_not_initialized = -161;
}

// Handlers run on the shard that owns the scanned blob. A borrowed handle
// is valid only during the callback. Retained handles are closed at shutdown
// unless the recovering component takes ownership explicitly.
struct blob_scan_handler {
    bool retain;
    std::function<int(uint32_t shard_id, spdk_blob*)> recover;
};

using blob_scan_handlers = std::map<blob_type, blob_scan_handler>;

void take_recovered_blob(uint32_t shard_id, spdk_blob* blob);

struct spdk_blob_store* global_blobstore(uint32_t shard_id);

struct spdk_io_channel* global_io_channel(uint32_t shard_id);

// Explicit durability barrier using the existing SPDK device flush.
void storage_flush(uint32_t shard_id, std::function<void(int)> complete);

blob_pool& global_blob_pool(uint32_t shard_id);

extern std::vector<std::pair<uint64_t, uint64_t>> g_bs_space;

using bm_complete = std::function<void (void *, int)>;

void
blobstore_init(std::string &bdev_name, const std::string& uuid, bool force,
        bm_complete cb_fn, void* args);

void
blobstore_fini(bm_complete cb_fn, void* args);

void
blobstore_load(std::string &bdev_name, bm_complete cb_fn,
        void* args, std::string *osd_uuid, blob_scan_handlers handlers);
