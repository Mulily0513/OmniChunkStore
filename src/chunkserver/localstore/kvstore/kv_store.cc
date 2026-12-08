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

#include "kv_store.h"
#include "kv_recovery.h"
#include "runtime/utils.h"

static void fail_open(kvstore* store, make_kvs_complete done, void* arg, int error) {
    store->stop([store, done = std::move(done), arg, error](void*, int) {
        delete store;
        done(arg, nullptr, error);
    }, nullptr);
}

static void finish_open(std::unique_ptr<kvstore> store, const make_kvs_complete& done, void* arg) {
    store->start();
    done(arg, store.release(), 0);
}

void make_kvstore(spdk_blob_store* bs, spdk_io_channel* channel, make_kvs_complete done, void* arg) {
    const auto shard = core_sharded::get_core_sharded().this_shard_id();
    auto attrs = std::make_shared<kv_xattr>(kv_xattr{.shard_id = shard});
    spdk_blob_xattr_opts opts{};
    opts.names = (char**)kv_xattr::xattr_names;
    opts.count = kv_xattr::xattr_count;
    opts.ctx = attrs.get();
    opts.get_value = kv_xattr::get_xattr_value;
    localstore::log_store::create(bs, channel, 4_MB, opts,
        [attrs, shard, done = std::move(done), arg](std::unique_ptr<localstore::log_store> log, int rc) {
            if (rc) { done(arg, nullptr, rc); return; }
            auto store = std::make_unique<kvstore>(std::move(log), shard);
            if (!store->buffers_ready()) return fail_open(store.release(), done, arg, -ENOMEM);
            finish_open(std::move(store), done, arg);
        });
}

void load_kvstore(spdk_blob_id id, spdk_blob_id checkpoint, spdk_blob_id pending,
                  spdk_blob_store* bs, spdk_io_channel* channel, make_kvs_complete done, void* arg, spdk_blob_id retired) {
    const auto shard = core_sharded::get_core_sharded().this_shard_id();
    localstore::log_store::open(bs, channel, id,
        [shard, checkpoint, pending, retired, done = std::move(done), arg](std::unique_ptr<localstore::log_store> log, int rc) mutable {
            if (rc) { done(arg, nullptr, rc); return; }
            auto* opened = log.release();
            opened->load_legacy_bounds([opened, shard, checkpoint, pending, retired, done = std::move(done), arg](void*, int rc) mutable {
                if (rc) {
                    opened->close([opened, done = std::move(done), arg, rc](void*, int) {
                        delete opened;
                        done(arg, nullptr, rc);
                    }, nullptr);
                    return;
                }
                auto* store = new kvstore(std::unique_ptr<localstore::log_store>(opened), shard);
                store->set_checkpoint_blobid(checkpoint, pending, retired);
                if (!store->buffers_ready()) return fail_open(store, std::move(done), arg, -ENOMEM);
                store->replay([store, done = std::move(done), arg](void*, int rc) mutable {
                    if (!rc) {
                        finish_open(std::unique_ptr<kvstore>(store), done, arg);
                        return;
                    }
                    fail_open(store, std::move(done), arg, rc);
                }, nullptr);
            }, nullptr);
        });
}

void register_kv_blob_recovery(blob_scan_handlers& handlers,
    const std::shared_ptr<std::vector<kv_recovery>>& recovered) {
    auto register_kv_blob = [&handlers, &recovered](blob_type type, spdk_blob_id kv_recovery::*member) {
        handlers.insert_or_assign(type, blob_scan_handler{false,
            [recovered, member](uint32_t shard, spdk_blob* blob) {
                if (read_blob_shard(blob) != shard) {
                    SPDK_ERRLOG("invalid KV metadata for blob %lu in shard %u\n",
                                spdk_blob_get_id(blob), shard);
                    return -EINVAL;
                }
                auto& entry = (*recovered)[shard];
                auto& id = entry.*member;
                if (!id) {
                    id = spdk_blob_get_id(blob);
                } else if (member == &kv_recovery::checkpoint && !entry.retired_checkpoint) {
                    // Promotion precedes old-checkpoint deletion and WAL reclaim.
                    // If both remain, either image plus the retained WAL is valid.
                    entry.retired_checkpoint = spdk_blob_get_id(blob);
                } else {
                    return -EUCLEAN;
                }
                return 0;
            }});
    };
    register_kv_blob(blob_type::kv, &kv_recovery::wal);
    register_kv_blob(blob_type::kv_checkpoint, &kv_recovery::checkpoint);
    register_kv_blob(blob_type::kv_checkpoint_new, &kv_recovery::new_checkpoint);

}
