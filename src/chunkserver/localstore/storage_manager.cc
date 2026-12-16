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

#include "localstore/objectstore/object_store.h"
#include "storage_manager.h"
#include "localstore/kvstore/kv_recovery.h"
#include "runtime/utils.h"
#include "runtime/shard_service.h"

#include <memory>

SPDK_LOG_REGISTER_COMPONENT(storage_log)

//记录多个核上的storage_manager
static sharded<storage_manager> g_st_mgr;

storage_manager& global_storage(uint32_t shard_id) {
    return g_st_mgr.on_shard(shard_id);
}

namespace {
template<typename Work>
void on_storage_shards(Work work, storage_op_complete done, void* arg) {
    auto& shards = core_sharded::get_core_sharded();
    const auto count = shards.count();
    auto* ctx = new utils::switch_core_context{
        .cb_fn = std::move(done), .arg = arg, .thread = spdk_get_thread(), .serror = 0
    };
    auto* complete = new utils::multi_complete(count, count, utils::switch_core_func, ctx);
    for (uint32_t id = 0; id < count; ++id) {
        const auto rc = shards.invoke_on(id, [work, id, complete] {
            work(id, [](void* arg, int rc) { static_cast<utils::context*>(arg)->complete(rc); }, complete);
        });
        if (rc) complete->complete(rc);
    }
}

void start_kv_shards(storage_op_complete done, void* arg) {
    g_st_mgr.prepare(core_sharded::get_core_sharded().count());
    on_storage_shards([](uint32_t id, storage_op_complete complete, void* arg) {
        g_st_mgr.start_shard(id).start(id, std::move(complete), arg);
    }, std::move(done), arg);
}
}

void storage_init(std::string& bdev_name, const std::string& uuid, bool force,
                  storage_op_complete cb_fn, void* arg) {
    blobstore_init(bdev_name, uuid, force,
        [done = std::move(cb_fn)](void* arg, int rc) mutable {
            if (rc) done(arg, rc);
            else start_kv_shards(std::move(done), arg);
        }, arg);
}

void storage_fini(storage_op_complete done, void* arg) {
    on_storage_shards([](uint32_t id, storage_op_complete complete, void* arg) {
        if (!g_st_mgr.shard_is_started(id)) { complete(arg, 0); return; }
        g_st_mgr.on_shard(id).stop(std::move(complete), arg);
    }, [done = std::move(done)](void* arg, int rc) {
        g_st_mgr.stop();
        blobstore_fini([done, rc](void* arg, int unload_rc) {
            done(arg, rc ? rc : unload_rc);
        }, arg);
    }, arg);
}

void storage_load(std::string& bdev_name, storage_op_complete cb_fn, void* arg,
                  std::string* osd_uuid, blob_scan_handlers handlers) {
    auto recovered = std::make_shared<std::vector<kv_recovery>>(
        core_sharded::get_core_sharded().count());
    register_kv_blob_recovery(handlers, recovered);

    blobstore_load(bdev_name, [recovered, done = std::move(cb_fn)](void* arg, int rc) mutable {
        if (rc) {
            done(arg, rc);
            return;
        }
        g_st_mgr.prepare(core_sharded::get_core_sharded().count());
        on_storage_shards([recovered](uint32_t id, storage_op_complete complete, void* arg) {
            const auto& blobs = (*recovered)[id];
            g_st_mgr.start_shard(id).load(id, blobs.wal, blobs.checkpoint,
                                      blobs.new_checkpoint, std::move(complete), arg,
                                      blobs.retired_checkpoint);
        }, std::move(done), arg);
    }, arg, osd_uuid, std::move(handlers));
}

object_store storage_manager::open_object_store(uint32_t shard_id) {
    return object_store(global_blobstore(shard_id), global_io_channel(shard_id));
}

void storage_manager::create_open_blob(uint32_t shard_id, const spdk_blob_opts& opts,
                      std::function<void(spdk_blob*, int)> complete) {
    struct request {
        spdk_blob_store* store;
        std::function<void(spdk_blob*, int)> complete;
    };
    auto* store = global_blobstore(shard_id);
    auto* pending = new request{store, std::move(complete)};
    spdk_bs_create_blob_ext(store, &opts, [](void* arg, spdk_blob_id id, int rc) {
        auto* pending = static_cast<request*>(arg);
        if (rc) {
            std::unique_ptr<request> owner(pending);
            owner->complete(nullptr, rc);
            return;
        }
        spdk_bs_open_blob(pending->store, id, [](void* arg, spdk_blob* blob, int rc) {
            std::unique_ptr<request> owner(static_cast<request*>(arg));
            owner->complete(blob, rc);
        }, pending);
    }, pending);
}
