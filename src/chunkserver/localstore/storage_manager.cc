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

static void
_storage_init(utils::context *ctx, uint32_t shard_id) {
  SPDK_INFOLOG(storage_log, "storage init, thread id %lu, shard %u\n", utils::get_spdk_thread_id(),
      shard_id);
  g_st_mgr.on_shard(shard_id).start(
    shard_id,
    [shard_id](void *arg, int serror){
      utils::context *ctx = (utils::context *)arg;
      SPDK_NOTICELOG("storage init done in shard %u.\n", core_sharded::get_core_sharded().this_shard_id());
      ctx->complete(serror);
    },
    ctx
  );
}

static void
start_kv_shards(storage_op_complete cb_fn, void* arg){
  auto &shard = core_sharded::get_core_sharded();
  auto cur_thread = spdk_get_thread();

  auto shard_num = core_sharded::get_core_sharded().count();
  auto ctx = new utils::switch_core_context{.cb_fn = std::move(cb_fn), .arg = arg, .thread = cur_thread, .serror = 0};
  utils::multi_complete *complete = new utils::multi_complete(shard_num, shard_num, utils::switch_core_func, ctx);
  g_st_mgr.start();

  SPDK_INFOLOG(storage_log, "storage init in thread id: %lu, shard_num %u\n",
      utils::get_spdk_thread_id(), shard_num);

  for(uint32_t shard_id = 0; shard_id < shard_num; shard_id++){
    shard.invoke_on(
      shard_id,
      [complete, shard_id](){
        _storage_init(complete, shard_id);
      }
    );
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

static void
_storage_fini(utils::context *ctx, uint32_t shard_id) {
  SPDK_INFOLOG(storage_log, "storage fini, thread id %lu, shard %u\n",
      utils::get_spdk_thread_id(), shard_id);

  if(!g_st_mgr.shard_is_started(shard_id)){
    ctx->complete(0);
    return;
  }
  g_st_mgr.on_shard(shard_id).stop(
    [shard_id](void *arg, int error){
        if (error) {
            SPDK_ERRLOG("storage_fini in shard %u, error:%s\n", shard_id, spdk_strerror(error));
        }
        utils::context *ctx = (utils::context *)arg;
        SPDK_INFOLOG(storage_log, "storage fini done in shard %u.\n", shard_id);
        ctx->complete(error);
        return;
    },
    ctx
  );
}


void
storage_fini(storage_op_complete cb_fn, void* arg){
  auto &shard = core_sharded::get_core_sharded();
  auto cur_thread = spdk_get_thread();

  auto fini_done = [cb_fn = std::move(cb_fn)](void *arg, int rerrno){
    g_st_mgr.stop();
    blobstore_fini([cb_fn, rerrno](void* arg, int unload_rc) {
        cb_fn(arg, rerrno ? rerrno : unload_rc);
    }, arg);
  };

  auto shard_num = core_sharded::get_core_sharded().count();
  auto ctx = new utils::switch_core_context{.cb_fn = std::move(fini_done), .arg = arg, .thread = cur_thread, .serror = 0};
  utils::multi_complete *complete = new utils::multi_complete(shard_num, shard_num, utils::switch_core_func, ctx);

  for(uint32_t shard_id = 0; shard_id < shard_num; shard_id++){
    shard.invoke_on(
      shard_id,
      [complete, shard_id](){
        _storage_fini(complete, shard_id);
      }
    );
  }
}

namespace {
void load_kv_shards(std::shared_ptr<const std::vector<kv_recovery>> recovered,
                    storage_op_complete cb_fn, void* arg) {
    auto& shards = core_sharded::get_core_sharded();
    auto shard_count = shards.count();
    auto* ctx = new utils::switch_core_context{
        .cb_fn = std::move(cb_fn), .arg = arg, .thread = spdk_get_thread(), .serror = 0
    };
    auto* complete = new utils::multi_complete(shard_count, shard_count, utils::switch_core_func, ctx);
    g_st_mgr.start();
    for (uint32_t shard_id = 0; shard_id < shard_count; ++shard_id) {
        shards.invoke_on(shard_id, [complete, recovered, shard_id]() {
            const auto& blobs = (*recovered)[shard_id];
            g_st_mgr.on_shard(shard_id).load(shard_id, blobs.wal, blobs.checkpoint,
                blobs.new_checkpoint, [](void* arg, int rc) {
                    static_cast<utils::context*>(arg)->complete(rc);
                }, complete);
        });
    }
}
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
        load_kv_shards(recovered, std::move(done), arg);
    }, arg, osd_uuid, std::move(handlers));
}
