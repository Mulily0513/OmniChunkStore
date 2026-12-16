#include <algorithm>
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

#include "blob_manager.h"
#include "runtime/units.h"
#include "runtime/utils.h"
#include "runtime/observability/io_metrics.h"
#include "localstore/core/flush_batcher.h"

#include <spdk/log.h>
#include <spdk/string.h>
#include <functional>
#include <string>
#include <assert.h>
#include <chrono>
#include <unordered_set>

SPDK_LOG_REGISTER_COMPONENT(blob_log)

static std::string default_blobstore_type = "omnistore";
constexpr uint64_t blob_unit_size = 512;
constexpr uint32_t blobstore_cluster_size = 1024 * 1024;

struct blobstore_manager {
	struct spdk_blob_store* blobstore{nullptr};
  struct spdk_bs_dev* device{nullptr};
  struct spdk_io_channel* channel{nullptr};
  blob_pool               pool;

  std::unordered_set<spdk_blob*> recovered;
  std::unique_ptr<localstore::flush_batcher> durability;
};

class blobstore_managers {
public:
  blobstore_managers(uint32_t size){
    _bs_mgrs.resize(size);
  }

  uint32_t size(){
    return _bs_mgrs.size();
  }

  void set_blobstore(uint32_t index, struct spdk_blob_store* blobstore){
    _bs_mgrs[index].blobstore = blobstore;
  }

  bool create_channel(uint32_t index, struct spdk_blob_store *blobstore){
    struct spdk_io_channel* channel = spdk_bs_alloc_io_channel(blobstore);
    _bs_mgrs[index].channel = channel;
    return channel != nullptr;
  }

  void free_channel(uint32_t index){
    auto channel = _bs_mgrs[index].channel;
    if (channel) {
      spdk_bs_free_io_channel(channel);
    }
    _bs_mgrs[index].channel = nullptr;
  }

  void start_blob_pool(uint32_t index, pool_create_complete cb_fn, void* arg){
    auto &pool = _bs_mgrs[index].pool;
    auto bs = _bs_mgrs[index].blobstore;
    if(!bs){
      cb_fn(arg, localstore::blobstore_not_initialized);
      return;
    }
    pool.set_blobstore(bs);
    pool.start(cb_fn, arg);
  }

  void stop_blob_pool(uint32_t index, pool_create_complete cb_fn, void* arg){
    auto &pool = _bs_mgrs[index].pool;
    pool.stop(cb_fn, arg);
  }

  struct spdk_blob_store* get_blobstore(uint32_t index){
    return _bs_mgrs[index].blobstore;
  }

  void set_device(uint32_t index, struct spdk_bs_dev* dev) { _bs_mgrs[index].device = dev; }
  struct spdk_bs_dev* get_device(uint32_t index) { return _bs_mgrs[index].device; }

  std::unique_ptr<localstore::flush_batcher>& get_durability(uint32_t index) {
    return _bs_mgrs[index].durability;
  }

  struct spdk_io_channel* get_channel(uint32_t index){
    return _bs_mgrs[index].channel;
  }

  blob_pool& get_blob_pool(uint32_t index){
    return _bs_mgrs[index].pool;
  }

  auto& recovered_blobs(uint32_t index) {
    return _bs_mgrs[index].recovered;
  }

private:
  std::vector<struct blobstore_manager> _bs_mgrs;
};

static std::shared_ptr<blobstore_managers> g_bs_mgr;

static void storage_flush_one(uint32_t shard_id, std::function<void(int)> complete) {
  auto started = std::chrono::steady_clock::now();
  complete = [done = std::move(complete), started](int rc) {
    observability::observe_stage("storage", "device_flush",
      std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - started).count(), rc);
    done(rc);
  };
  auto* dev = g_bs_mgr->get_device(shard_id);
  auto* bdev = dev && dev->get_base_bdev ? dev->get_base_bdev(dev) : nullptr;
  if (!bdev || !spdk_bdev_io_type_supported(bdev, SPDK_BDEV_IO_TYPE_FLUSH)) {
    complete(-ENOTSUP); return;
  }
  struct flush_context {
    spdk_bdev_desc* descriptor;
    spdk_io_channel* channel;
    std::function<void(int)> complete;
  };
  spdk_bdev_desc* descriptor = nullptr;
  int rc = spdk_bdev_open_ext(spdk_bdev_get_name(bdev), true,
    [](spdk_bdev_event_type, spdk_bdev*, void*) {}, nullptr, &descriptor);
  if (rc) { complete(rc); return; }
  auto* channel = spdk_bdev_get_io_channel(descriptor);
  if (!channel) { spdk_bdev_close(descriptor); complete(-ENOMEM); return; }
  auto* ctx = new flush_context{descriptor, channel, std::move(complete)};
  rc = spdk_bdev_flush(descriptor, channel, 0,
      spdk_bdev_get_num_blocks(bdev) * spdk_bdev_get_block_size(bdev),
      [](spdk_bdev_io* io, bool success, void* arg) {
    auto* ctx = static_cast<flush_context*>(arg);
    spdk_bdev_free_io(io);
    spdk_put_io_channel(ctx->channel);
    spdk_bdev_close(ctx->descriptor);
    auto done = std::move(ctx->complete);
    delete ctx;
    done(success ? 0 : -EIO);
  }, ctx);
  if (rc) {
    spdk_put_io_channel(channel);
    spdk_bdev_close(descriptor);
    auto done = std::move(ctx->complete);
    delete ctx;
    done(rc);
  }
}

void storage_flush(uint32_t shard_id, std::function<void(int)> complete) {
  const auto started = std::chrono::steady_clock::now();
  auto& durability = g_bs_mgr->get_durability(shard_id);
  if (!durability) {
    durability = std::make_unique<localstore::flush_batcher>(
      [shard_id](auto done) { storage_flush_one(shard_id, std::move(done)); },
      [](std::function<void()> run) {
        struct dispatch {
          // Keep the batcher alive until its scheduled dispatch has run.
          std::shared_ptr<blobstore_managers> owner;
          std::function<void()> run;
        };
        auto* ctx = new dispatch{g_bs_mgr, std::move(run)};
        auto invoke = [](void* arg) {
          std::unique_ptr<dispatch> ctx(static_cast<dispatch*>(arg));
          ctx->run();
        };
        if (spdk_thread_send_msg(spdk_get_thread(), invoke, ctx) != 0) {
          // Scheduling failure may reduce batching, never durability.
          invoke(ctx);
        }
      });
  }
  durability->flush([done = std::move(complete), started](int rc) {
    observability::observe_stage("storage", "durable_flush",
      std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - started).count(), rc);
    done(rc);
  });
}

//记录blobstore在bdev中的范围，blobstore_load时需要用到
std::vector<std::pair<uint64_t, uint64_t>> g_bs_space;

/// TODO(sunyifang): 现在都是单核的
struct spdk_blob_store* global_blobstore(uint32_t shard_id) {
    assert(shard_id < g_bs_mgr->size());
    return g_bs_mgr->get_blobstore(shard_id);
}

struct spdk_io_channel* global_io_channel(uint32_t shard_id) {
    assert(shard_id < g_bs_mgr->size());
    return g_bs_mgr->get_channel(shard_id);
}

void take_recovered_blob(uint32_t shard_id, spdk_blob* blob) {
    g_bs_mgr->recovered_blobs(shard_id).erase(blob);
}

blob_pool& global_blob_pool(uint32_t shard_id) {
    assert(shard_id < g_bs_mgr->size());
    return g_bs_mgr->get_blob_pool(shard_id);
}

static void
omnistore_event_cb(enum spdk_bdev_event_type type, struct spdk_bdev *bdev,
       void *event_ctx)
{
  SPDK_WARNLOG("Unsupported bdev event now. type: %d\n", type);
}


struct bm_context {
  char *uuid_buf;
  uint32_t uuid_len;
  bm_complete cb_fn;
  void*       args;
  std::string *osd_uuid;
  struct spdk_blob *blob;
  std::string bdev_name;
  bool force;
  uint64_t bs_start_offset;
  uint64_t bs_length;
  uint32_t shard_id;
  std::shared_ptr<const blob_scan_handlers> handlers;
};

struct create_blob_ctx {
  struct bm_context *ctx;
  blob_type type;
  struct spdk_blob_store *bs;
  spdk_blob_id blobid;
};

/*************** Star of blobstore_init ****************/

static void blob_pool_complete(void *cb_arg, int bserrno) {
  struct bm_context *ctx = (struct bm_context *)cb_arg;
  if (bserrno) {
    SPDK_ERRLOG("close super blob in shard %u failed %s\n", ctx->shard_id, spdk_strerror(bserrno));
    ctx->cb_fn(ctx->args, bserrno);
    spdk_free(ctx->uuid_buf);
    delete ctx;
    return;
  }

  ctx->cb_fn(ctx->args, 0);
  spdk_free(ctx->uuid_buf);
  delete ctx;
}

static void close_super_done(void *cb_arg, int bserrno){
  struct bm_context *ctx = (struct bm_context *)cb_arg;
  if (bserrno) {
    SPDK_ERRLOG("close super blob in shard %u failed %s\n", ctx->shard_id, spdk_strerror(bserrno));
    ctx->cb_fn(ctx->args, bserrno);
    spdk_free(ctx->uuid_buf);
    delete ctx;
    return;
  }

  SPDK_NOTICELOG("close super blob done, in shard: %u\n", ctx->shard_id);

  g_bs_mgr->start_blob_pool(ctx->shard_id, blob_pool_complete, ctx);
}

static void write_super_complete(void *arg, int rberrno){
  struct bm_context *ctx = (struct bm_context *)arg;
  if (rberrno) {
      SPDK_ERRLOG("write super blob in shard %u failed:%s\n", ctx->shard_id, spdk_strerror(rberrno));
      ctx->cb_fn(ctx->args, rberrno);
      spdk_free(ctx->uuid_buf);
      delete ctx;
      return;
  }

  SPDK_INFOLOG(blob_log, "write uuid to super blob done, in shard: %u\n", ctx->shard_id);
  spdk_blob_close(ctx->blob, close_super_done, ctx);
}

void open_blob_complete(void *arg, struct spdk_blob *blob, int objerrno){
  struct create_blob_ctx *bc = (struct create_blob_ctx*)arg;
  struct bm_context *ctx = bc->ctx;
  if(objerrno){
    SPDK_ERRLOG("open super blob id of blob %lu in shard: %u failed: %s\n",
        bc->blobid, ctx->shard_id, spdk_strerror(objerrno));
    bc->ctx->cb_fn(bc->ctx->args, objerrno);
    spdk_free(bc->ctx->uuid_buf);
    delete bc->ctx;
    delete bc;
    return;
  }

  ctx->blob = blob;
  SPDK_INFOLOG(blob_log, "open super blob: %lu done, write uuid %s to super blob in shard: %u\n",
                     bc->blobid, bc->ctx->uuid_buf, ctx->shard_id);
  // write uuid to super blob
  auto channel = global_io_channel(ctx->shard_id);
  spdk_blob_io_write(blob, channel, bc->ctx->uuid_buf, 0,
                     bc->ctx->uuid_len / blob_unit_size, write_super_complete, bc->ctx);
  delete bc;
}

static void
set_super_complete(void *cb_arg, int bserrno)
{
  struct create_blob_ctx *bc = (struct create_blob_ctx *)cb_arg;
  if (bserrno)
  {
    SPDK_ERRLOG("set super blob id of blob %lu in shard: %u failed: %s\n",
                bc->blobid, bc->ctx->shard_id, spdk_strerror(bserrno));
    bc->ctx->cb_fn(bc->ctx->args, bserrno);
    spdk_free(bc->ctx->uuid_buf);
    delete bc->ctx;
    delete bc;
    return;
  }

  SPDK_INFOLOG(blob_log, "set super blob: %lu in shard: %u done\n", bc->blobid, bc->ctx->shard_id);
  spdk_bs_open_blob(bc->bs, bc->blobid, open_blob_complete, bc);
}

static void create_super_blob_done(void *arg, spdk_blob_id blobid, int objerrno)
{
  struct create_blob_ctx *bc = (struct create_blob_ctx *)arg;
  struct bm_context *ctx = bc->ctx;

  if (objerrno)
  {
    SPDK_ERRLOG("create super blob in shard %u failed:%s\n", ctx->shard_id, spdk_strerror(objerrno));
    ctx->cb_fn(ctx->args, objerrno);
    spdk_free(bc->ctx->uuid_buf);
    delete ctx;
    delete bc;
    return;
  }

  SPDK_INFOLOG(blob_log, "create super blob: %lu in shard: %u done\n", blobid, ctx->shard_id);
  bc->blobid = blobid;
  spdk_bs_set_super(bc->bs, blobid, set_super_complete, bc);
}

static void
super_get_xattr_value(void *arg, const char *name, const void **value, size_t *value_len)
{
  struct create_blob_ctx *ctx = (struct create_blob_ctx *)arg;

  if (!strcmp("type", name))
  {
    *value = &(ctx->type);
    *value_len = sizeof(ctx->type);
    return;
  }
  *value = NULL;
  *value_len = 0;
}

/**
 * spdk_bs_init：初始化blobstore
 */
static void
bs_init_complete(void *args, struct spdk_blob_store *bs, int bserrno)
{
  struct bm_context *ctx = (struct bm_context *)args;

  if (bserrno)
  {
    SPDK_ERRLOG("blobstore init in shard %u failed: %s\n", ctx->shard_id, spdk_strerror(bserrno));
    // SPDK destroys the device on init/load failure; do not retain a dangling
    // pointer for shutdown or observability.
    g_bs_mgr->set_device(ctx->shard_id, nullptr);
    ctx->cb_fn(ctx->args, bserrno);
    spdk_free(ctx->uuid_buf);
    delete ctx;
    return;
  }

  g_bs_mgr->set_blobstore(ctx->shard_id, bs);
  if (!g_bs_mgr->create_channel(ctx->shard_id, bs)) {
    SPDK_ERRLOG("blobstore IO channel allocation failed in shard %u\n", ctx->shard_id);
    ctx->cb_fn(ctx->args, -ENOMEM);
    spdk_free(ctx->uuid_buf);
    delete ctx;
    return;
  }

  uint64_t free = spdk_bs_free_cluster_count(bs);
  SPDK_INFOLOG(blob_log, "blobstore has FREE clusters of %lu, in thread %lu, in shard %u\n",
      free, utils::get_spdk_thread_id(), core_sharded::get_core_sharded().this_shard_id());

  struct create_blob_ctx *bc = new create_blob_ctx();
  bc->type = blob_type::super_blob;
  bc->ctx = ctx;
  bc->bs = bs;

  struct spdk_blob_opts opts;
  spdk_blob_opts_init(&opts, sizeof(opts));
  opts.num_clusters = 4_MB / spdk_bs_get_cluster_size(bs);
  opts.thin_provision = false;
  opts.use_extent_table = false;
  char *xattr_names[] = {"type"};
  opts.xattrs.count = SPDK_COUNTOF(xattr_names);
  opts.xattrs.names = xattr_names;
  opts.xattrs.ctx = bc;
  opts.xattrs.get_value = super_get_xattr_value;
  spdk_bs_create_blob_ext(bs, &opts, create_super_blob_done, bc);
}

/**
 * spdk_bs_init, 初始化blobstore
 */
static void
bs_init(void *arg, int bserrno) {
    struct bm_context *ctx = (struct bm_context *)arg;

    if (bserrno) {
        g_bs_mgr->set_device(ctx->shard_id, nullptr);
        ctx->cb_fn(ctx->args, bserrno);
        spdk_free(ctx->uuid_buf);
        delete ctx;
        return;
    }

    //spdk_bs_load失败后，bs会释放，bs->dev也会释放，需要重新生成bs_dev
    struct spdk_bs_opts opts = {};
    spdk_bs_opts_init(&opts, sizeof(opts));
    memset(opts.bstype.bstype, 0, sizeof(opts.bstype.bstype));
    default_blobstore_type.copy(opts.bstype.bstype, SPDK_BLOBSTORE_TYPE_LENGTH - 1);
    opts.cluster_sz = blobstore_cluster_size;
    opts.start_offset = ctx->bs_start_offset;
	  opts.length = ctx->bs_length;

    struct spdk_bs_dev *bs_dev = NULL;
    int rc = spdk_bdev_create_bs_dev_ext(ctx->bdev_name.c_str(), omnistore_event_cb, NULL, &bs_dev);
    if (rc != 0) {
      SPDK_ERRLOG("create bs_dev in shard %u failed: %s\n", ctx->shard_id, spdk_strerror(-rc));
      ctx->cb_fn(ctx->args, rc);
      spdk_free(ctx->uuid_buf);
      delete ctx;
      return;
    }

    SPDK_INFOLOG(blob_log, "blobstore init in shard %u ...\n", ctx->shard_id);
    g_bs_mgr->set_device(ctx->shard_id, bs_dev);
    spdk_bs_init(bs_dev, &opts, bs_init_complete, ctx);
}

static void fail_blobstore_init(bm_context* ctx, int rc) {
    g_bs_mgr->set_device(ctx->shard_id, nullptr);
    ctx->cb_fn(ctx->args, rc);
    spdk_free(ctx->uuid_buf);
    delete ctx;
}

static void probe_empty_blobstore(bm_context* ctx) {
    constexpr size_t bytes = 4096;
    struct probe {
        bm_context* init;
        spdk_bdev_desc* desc = nullptr;
        spdk_io_channel* channel = nullptr;
        void* data = nullptr;
    };
    auto* pending = new probe{ctx};
    auto finish = [](probe* pending, int rc) {
        auto* ctx = pending->init;
        if (pending->data) spdk_free(pending->data);
        if (pending->channel) spdk_put_io_channel(pending->channel);
        if (pending->desc) spdk_bdev_close(pending->desc);
        delete pending;
        if (rc) fail_blobstore_init(ctx, rc);
        else bs_init(ctx, 0);
    };
    auto rc = spdk_bdev_open_ext(ctx->bdev_name.c_str(), false,
        [](spdk_bdev_event_type, spdk_bdev*, void*) {}, nullptr, &pending->desc);
    if (rc) { finish(pending, rc); return; }
    pending->channel = spdk_bdev_get_io_channel(pending->desc);
    pending->data = spdk_malloc(bytes, bytes, nullptr, SPDK_ENV_SOCKET_ID_ANY, SPDK_MALLOC_DMA);
    if (!pending->channel || !pending->data) { finish(pending, -ENOMEM); return; }
    // A bad signature and a damaged superblock can both return EILSEQ.
    // Only an all-zero superblock permits automatic initialization.
    rc = spdk_bdev_read(pending->desc, pending->channel, pending->data,
        ctx->bs_start_offset, bytes, [](spdk_bdev_io* io, bool success, void* arg) {
            auto* pending = static_cast<probe*>(arg);
            auto* ctx = pending->init;
            auto* data = static_cast<const unsigned char*>(pending->data);
            const bool empty = success && std::all_of(data, data + bytes,
                [](unsigned char b) { return b == 0; });
            spdk_bdev_free_io(io);
            spdk_free(pending->data);
            spdk_put_io_channel(pending->channel);
            spdk_bdev_close(pending->desc);
            delete pending;
            if (empty) bs_init(ctx, 0);
            else fail_blobstore_init(ctx, success ? -EILSEQ : -EIO);
        }, pending);
    if (rc) finish(pending, rc);
}

static void
bs_read_complete(void *args, struct spdk_blob_store *bs, int bserrno)
{
  struct bm_context *ctx = (struct bm_context *)args;

  SPDK_INFOLOG(blob_log, "blobstore read done, in shard %u\n", ctx->shard_id);
  if (bserrno == 0) {
    SPDK_WARNLOG("There is data on the disk!\n");

    if (ctx->force) {
        SPDK_WARNLOG("\'--force\' option configured, force to mkfs!\n");
        // 要先把已经load的 blobstore destroy掉
        spdk_bs_destroy(bs, bs_init, ctx);
        return;
    } else {
        SPDK_ERRLOG("If you intend to mkfs arbitrarily, please use \'--force\' option.\n");
        g_bs_mgr->set_blobstore(ctx->shard_id, bs);
        g_bs_mgr->create_channel(ctx->shard_id, bs);
        ctx->cb_fn(ctx->args, localstore::blobstore_not_empty);
        spdk_free(ctx->uuid_buf);
        delete ctx;
        return;
    }
  }

  if (bserrno == -EILSEQ) probe_empty_blobstore(ctx);
  else fail_blobstore_init(ctx, bserrno);
}

static void
_blobstore_init(bm_complete cb_fn, void* args, std::string &bdev_name, std::string &uuid, bool force, uint32_t shard_id){
  struct spdk_bs_dev *bs_dev = NULL;
  int rc = spdk_bdev_create_bs_dev_ext(bdev_name.c_str(), omnistore_event_cb, NULL, &bs_dev);
  if (rc != 0) {
    SPDK_ERRLOG("create bs_dev in shard %u failed: %s\n", shard_id, spdk_strerror(-rc));
    cb_fn(args, rc);
    return;
  }

  uint64_t cluster_count = bs_dev->blockcnt / (blobstore_cluster_size / bs_dev->blocklen);
  auto core_count = core_sharded::get_core_sharded().count();
  uint64_t cluster_count_per_core = cluster_count / core_count;
  uint64_t start_cluster = shard_id * cluster_count_per_core;
  uint64_t bs_start_offset = start_cluster * blobstore_cluster_size;
  uint64_t bs_length = cluster_count_per_core * blobstore_cluster_size;

  g_bs_space[shard_id] = std::make_pair(bs_start_offset, bs_length);
  SPDK_INFOLOG(blob_log, "shard_id %u, cluster_count %lu, core_count %u, cluster_count_per_core %lu, start_cluster %lu, bs_start_offset %lu, bs_length %lu\n",
      shard_id, cluster_count, core_count, cluster_count_per_core, start_cluster, bs_start_offset, bs_length);


  SPDK_INFOLOG(blob_log, "blobstore init in shard %u ...\n", shard_id);
  auto ctx = new bm_context{.cb_fn = std::move(cb_fn), .args = args, .osd_uuid = nullptr, .bdev_name = bdev_name,
          .force = force, .bs_start_offset = bs_start_offset, .bs_length = bs_length, .shard_id = shard_id};
  ctx->uuid_len = 4096;
  ctx->uuid_buf = (char*)spdk_zmalloc(ctx->uuid_len, 0x1000, NULL, SPDK_ENV_LCORE_ID_ANY, SPDK_MALLOC_DMA);
  uuid.copy(ctx->uuid_buf, ctx->uuid_len - 1);

  struct spdk_bs_opts opts = {};
  spdk_bs_opts_init(&opts, sizeof(opts));
  opts.cluster_sz = blobstore_cluster_size;
  opts.start_offset = bs_start_offset;
	opts.length = bs_length;
  g_bs_mgr->set_device(shard_id, bs_dev);
  spdk_bs_load(bs_dev, &opts, bs_read_complete, ctx);
}

static void
_blobstore_init(std::string bdev_name, std::string uuid, bool force, utils::context *ctx, uint32_t shard_id){
  SPDK_INFOLOG(blob_log, "blobstore init, thread id %lu, shard %u\n", utils::get_spdk_thread_id(),
      core_sharded::get_core_sharded().this_shard_id());

  _blobstore_init([shard_id](void *arg, int serror){
      utils::context *ctx = (utils::context *)arg;
      SPDK_INFOLOG(blob_log, "blobstore init done, in shard %u\n", shard_id);
      ctx->complete(serror);
    },
  ctx, bdev_name, uuid, force, shard_id);
}

void
blobstore_init(std::string &bdev_name, const std::string& uuid, bool force, bm_complete cb_fn, void* args){
  auto &shard = core_sharded::get_core_sharded();

  auto cur_thread = spdk_get_thread();
  SPDK_NOTICELOG("blobstore init, from thread id: %lu\n", utils::get_spdk_thread_id());

  auto shard_num = core_sharded::get_core_sharded().count();
  g_bs_mgr = std::make_shared<blobstore_managers>(shard_num);
  g_bs_space.resize(shard_num);

  auto ctx = new utils::switch_core_context{.cb_fn = std::move(cb_fn), .arg = args, .thread = cur_thread, .serror = 0};
  utils::multi_complete *complete = new utils::multi_complete(shard_num, shard_num, utils::switch_core_func, ctx);

  for (uint32_t shard_id = 0; shard_id < shard_num; shard_id++){
    const auto rc = shard.invoke_on(
      shard_id,
      [bdev_name = bdev_name, uuid, force, complete, shard_id](){
        _blobstore_init(bdev_name, std::move(uuid), force, complete, shard_id);
      }
    );
    if (rc) complete->complete(rc);
  }
}
/*************** End of blobstore_init ****************/

/*************** Start of blobstore_load ****************/
/**
 * spdk_bs_load：加载已经存在的blobstore
 */
static void
load_done(void *args, int bserrno) {
  struct bm_context *ctx = (struct bm_context *)args;

  // The preallocation cache is optional when reopening a full device.
  if (bserrno && bserrno != -ENOSPC) {
    SPDK_ERRLOG("blob_manager load_done in shard %u failed %s\n", ctx->shard_id, spdk_strerror(bserrno));
    ctx->cb_fn(ctx->args, bserrno);
    delete ctx;
    return;
  }

  SPDK_INFOLOG(blob_log, "blob_manager load_done, in shard %u, call cb_fn(args, 0)\n", ctx->shard_id);
  ctx->cb_fn(ctx->args, 0);
  delete ctx;
}

static void blob_iter_complete(void* arg, spdk_blob* blob, int rc);

static void scan_failed(bm_context* ctx, int rc) {
  SPDK_ERRLOG("blob scan failed in shard %u: %s\n", ctx->shard_id, spdk_strerror(rc));
  auto done = std::move(ctx->cb_fn);
  auto* arg = ctx->args;
  delete ctx;
  done(arg, rc);
}

static void advance_scan(bm_context* ctx, spdk_blob* iter_blob, int rc) {
  if (rc) {
    struct failure {
      bm_context* ctx;
      int rc;
    };
    spdk_blob_close(iter_blob, [](void* arg, int) {
      std::unique_ptr<failure> failed(static_cast<failure*>(arg));
      scan_failed(failed->ctx, failed->rc);
    }, new failure{ctx, rc});
    return;
  }
  spdk_bs_iter_next(g_bs_mgr->get_blobstore(ctx->shard_id), iter_blob, blob_iter_complete, ctx);
}

static void blob_iter_complete(void* arg, spdk_blob* blob, int rc) {
  auto* ctx = static_cast<bm_context*>(arg);
  if (rc == -ENOENT) {
    g_bs_mgr->start_blob_pool(ctx->shard_id, load_done, ctx);
    return;
  }
  if (rc) {
    scan_failed(ctx, rc);
    return;
  }

  const void* value = nullptr;
  size_t size = 0;
  blob_type type;
  if (spdk_blob_get_xattr_value(blob, "type", &value, &size) != 0 ||
      !value || size != sizeof(type)) {
    advance_scan(ctx, blob, -EINVAL);
    return;
  }
  std::memcpy(&type, value, sizeof(type));

  const auto handler = ctx->handlers->find(type);
  if (type != blob_type::free && handler == ctx->handlers->end()) {
    advance_scan(ctx, blob, 0);
    return;
  }
  if (type != blob_type::free && !handler->second.retain) {
    advance_scan(ctx, blob, handler->second.recover(ctx->shard_id, blob));
    return;
  }

  // Advancing the iterator closes its reference. Acquire a separate one for
  // the pool or for the recovery consumer before advancing.
  struct open_context {
    bm_context* scan;
    spdk_blob* iter_blob;
    const blob_scan_handler* handler;
  };
  auto* open = new open_context{ctx, blob, type == blob_type::free ? nullptr : &handler->second};
  spdk_bs_open_blob(g_bs_mgr->get_blobstore(ctx->shard_id), spdk_blob_get_id(blob),
    [](void* arg, spdk_blob* opened, int rc) {
      std::unique_ptr<open_context> open(static_cast<open_context*>(arg));
      auto* ctx = open->scan;
      if (!rc && open->handler) {
        g_bs_mgr->recovered_blobs(ctx->shard_id).insert(opened);
        rc = open->handler->recover(ctx->shard_id, opened);
      } else if (!rc) {
        g_bs_mgr->get_blob_pool(ctx->shard_id).load_existing({opened, spdk_blob_get_id(opened)});
      }
      advance_scan(ctx, open->iter_blob, rc);
    }, open);
}

static void close_super_complete(void *cb_arg, int bserrno){
  struct bm_context *ctx = (struct bm_context *)cb_arg;
  if (bserrno) {
    SPDK_ERRLOG("close super blob in shard %u failed %s\n", ctx->shard_id, spdk_strerror(bserrno));
    ctx->cb_fn(ctx->args, bserrno);
    delete ctx;
    return;
  }

  auto bs = g_bs_mgr->get_blobstore(ctx->shard_id);
  SPDK_INFOLOG(blob_log, "close super blob done, in shard %u\n", ctx->shard_id);
  // 读取每个blob的xattr，放入map中，准备还原blob运行状态
  spdk_bs_iter_first(bs, blob_iter_complete, ctx);
}

static void read_super_blob_complete(void *arg, int bserrno) {
  struct bm_context *ctx = (struct bm_context *)arg;

  if (bserrno) {
    SPDK_ERRLOG("open super blob in shard %u failed %s\n", ctx->shard_id, spdk_strerror(bserrno));
    ctx->cb_fn(ctx->args, bserrno);
    if(ctx->uuid_buf)
        spdk_free(ctx->uuid_buf);
    delete ctx;
    return;
  }

  SPDK_INFOLOG(blob_log, "read super blob done, in shard %u, uuid %s\n", ctx->shard_id, ctx->uuid_buf);
  if(ctx->osd_uuid)
      *(ctx->osd_uuid) = ctx->uuid_buf;
  spdk_free(ctx->uuid_buf);

  spdk_blob_close(ctx->blob, close_super_complete, ctx);
}

static void open_super_blob_complete(void *arg, struct spdk_blob *blob, int objerrno){
  struct bm_context *ctx = (struct bm_context *)arg;
  if (objerrno) {
    SPDK_ERRLOG("open super blob in shard %u failed %s\n", ctx->shard_id, spdk_strerror(objerrno));
    ctx->cb_fn(ctx->args, objerrno);
    delete ctx;
    return;
  }

  ctx->blob = blob;
  auto channel = global_io_channel(ctx->shard_id);
  ctx->uuid_len = 4096;
  ctx->uuid_buf = (char*)spdk_zmalloc(ctx->uuid_len, 0x1000, NULL, SPDK_ENV_LCORE_ID_ANY, SPDK_MALLOC_DMA);
  spdk_blob_io_read(blob, channel, ctx->uuid_buf, 0,
		      ctx->uuid_len / blob_unit_size,
		      read_super_blob_complete, ctx);
}

static void get_super_complete(void *cb_arg, spdk_blob_id blobid, int bserrno){
  struct bm_context *ctx = (struct bm_context *)cb_arg;
  if (bserrno) {
    SPDK_ERRLOG("get super in shard %u failed %s\n", ctx->shard_id, spdk_strerror(bserrno));
    ctx->cb_fn(ctx->args, bserrno);
    delete ctx;
    return;
  }

  auto bs = g_bs_mgr->get_blobstore(ctx->shard_id);
  SPDK_INFOLOG(blob_log, "get super blob: %lu in shard %u done\n", blobid, ctx->shard_id);
  spdk_bs_open_blob(bs, blobid, open_super_blob_complete, ctx);
}

static void
bs_load_complete(void *args, struct spdk_blob_store *bs, int bserrno)
{
  struct bm_context *ctx = (struct bm_context *)args;

  if (bserrno) {
    SPDK_ERRLOG("blobstore load failed, do you have blobstore on this disk? %s\n", spdk_strerror(bserrno));
    g_bs_mgr->set_device(ctx->shard_id, nullptr);
    ctx->cb_fn(ctx->args, bserrno);
    delete ctx;
    return;
  }

  SPDK_INFOLOG(blob_log, "blobstore load success, in shard %u\n", ctx->shard_id);
  g_bs_mgr->set_blobstore(ctx->shard_id, bs);
  if (!g_bs_mgr->create_channel(ctx->shard_id, bs)) {
    SPDK_ERRLOG("blobstore IO channel allocation failed in shard %u\n", ctx->shard_id);
    ctx->cb_fn(ctx->args, -ENOMEM);
    delete ctx;
    return;
  }

  uint64_t free = spdk_bs_free_cluster_count(bs);
  SPDK_INFOLOG(blob_log, "blobstore has FREE clusters of %lu, in thread %lu, shard %u\n",
      free, utils::get_spdk_thread_id(), core_sharded::get_core_sharded().this_shard_id());
  spdk_bs_get_super(bs, get_super_complete, ctx);
}

static void
_blobstore_load(std::string &bdev_name, bm_complete cb_fn, void* args, std::string *osd_uuid, uint32_t shard_id,
                std::shared_ptr<const blob_scan_handlers> handlers) {
  struct spdk_bs_dev *bs_dev = NULL;

  int rc = spdk_bdev_create_bs_dev_ext(bdev_name.c_str(), omnistore_event_cb, NULL, &bs_dev);
  if (rc != 0) {
    SPDK_ERRLOG("create bs_dev in shard %u failed: %s\n", shard_id, spdk_strerror(-rc));
    cb_fn(args, rc);
    return;
  }

  if(shard_id >= g_bs_space.size()){
    SPDK_ERRLOG("The blobstore space scope has not been configured, in shard %u\n", shard_id);
    cb_fn(args, -EINVAL);
    return;
  }
  uint64_t bs_start_offset = g_bs_space[shard_id].first;
  uint64_t bs_length = g_bs_space[shard_id].second;

  auto ctx = new bm_context{.cb_fn = cb_fn, .args = args, .osd_uuid = osd_uuid, .shard_id = shard_id,
                            .handlers = std::move(handlers)};

  struct spdk_bs_opts opts = {};
  spdk_bs_opts_init(&opts, sizeof(opts));
  opts.cluster_sz = blobstore_cluster_size;
  opts.start_offset = bs_start_offset;
	opts.length = bs_length;
  g_bs_mgr->set_device(shard_id, bs_dev);
  spdk_bs_load(bs_dev, &opts, bs_load_complete, ctx);
}

static void
_blobstore_load(std::string bdev_name, std::string *osd_uuid, utils::context *ctx, uint32_t shard_id,
                std::shared_ptr<const blob_scan_handlers> handlers){
  SPDK_INFOLOG(blob_log, "blobstore load, thread id %lu, shard %u\n", utils::get_spdk_thread_id(),
      core_sharded::get_core_sharded().this_shard_id());

  _blobstore_load(
    bdev_name,
    [shard_id](void *arg, int serror){
      utils::context *ctx = (utils::context *)arg;
      SPDK_INFOLOG(blob_log, "blobstore load done, in shard %u\n", shard_id);
      ctx->complete(serror);
    },
    ctx,
    osd_uuid,
    shard_id,
    std::move(handlers)
  );
}

void
blobstore_load(std::string &bdev_name, bm_complete cb_fn, void* args, std::string *osd_uuid,
               blob_scan_handlers handlers){
  auto &shard = core_sharded::get_core_sharded();

  auto shard_num = core_sharded::get_core_sharded().count();
  if(g_bs_space.size() != shard_num){
    cb_fn(args, -EINVAL);
    return;
  }
  g_bs_mgr = std::make_shared<blobstore_managers>(shard_num);

  auto cur_thread = spdk_get_thread();
  auto ctx = new utils::switch_core_context{.cb_fn = std::move(cb_fn), .arg = args, .thread = cur_thread, .serror = 0};
  utils::multi_complete *complete = new utils::multi_complete(shard_num, shard_num, utils::switch_core_func, ctx);

  auto scan_handlers = std::make_shared<const blob_scan_handlers>(std::move(handlers));
  for (uint32_t shard_id = 0; shard_id < shard_num; shard_id++){
    const auto rc = shard.invoke_on(shard_id, [bdev_name, osd_uuid, complete, shard_id, scan_handlers](){
      _blobstore_load(bdev_name, shard_id == 0 ? osd_uuid : nullptr, complete, shard_id, scan_handlers);
    });
    if (rc) complete->complete(rc);
  }
}
/*************** End of blobstore_load ****************/

/*************** Start of blobstore_fini ****************/
/**
 * spdk_bs_unload 卸载blobstore
 */
static void
bs_fini_complete(void *args, int bserrno)
{
  struct bm_context *ctx = (struct bm_context *)args;

  if (bserrno) {
    SPDK_ERRLOG("blobstore unload in shard %u  failed: %s\n", ctx->shard_id, spdk_strerror(bserrno));
    ctx->cb_fn(ctx->args, bserrno);
    delete ctx;
    return;
  }

  SPDK_INFOLOG(blob_log, "blobstore unload success in shard %u.\n", ctx->shard_id);
  g_bs_mgr->set_blobstore(ctx->shard_id, nullptr);
  g_bs_mgr->set_device(ctx->shard_id, nullptr);
  ctx->cb_fn(ctx->args, 0);
  delete ctx;
}

static void pool_stop_complete(void *args, int bserrno) {
  struct bm_context *ctx = (struct bm_context *)args;

  if (bserrno) {
    SPDK_ERRLOG("blobpool stop in shard %u failed: %s\n", ctx->shard_id, spdk_strerror(bserrno));
    ctx->cb_fn(ctx->args, bserrno);
    delete ctx;
    return;
  }

  auto bs = g_bs_mgr->get_blobstore(ctx->shard_id);
  SPDK_INFOLOG(blob_log, "blobstore unload in shard %u ...\n", ctx->shard_id);
  spdk_bs_unload(bs, bs_fini_complete, ctx);
}

static void close_unclaimed_blobs(void* arg, int rc) {
  auto* ctx = static_cast<bm_context*>(arg);
  if (rc) {
    SPDK_ERRLOG("close unclaimed blob in shard %u failed: %s\n", ctx->shard_id, spdk_strerror(rc));
  }
  auto& recovered = g_bs_mgr->recovered_blobs(ctx->shard_id);
  if (!recovered.empty()) {
    auto entry = recovered.begin();
    auto* blob = *entry;
    recovered.erase(entry);
    spdk_blob_close(blob, close_unclaimed_blobs, ctx);
    return;
  }
  g_bs_mgr->stop_blob_pool(ctx->shard_id, pool_stop_complete, ctx);
}

static void
_blobstore_fini(bm_complete cb_fn, void* args, uint32_t shard_id)
{
  // A partially failed startup can leave a shard without a BlobStore. SPDK's
  // unload/free-channel APIs require valid handles, even on shutdown.
  if (g_bs_mgr && shard_id < g_bs_mgr->size() &&
      g_bs_mgr->get_blobstore(shard_id)) {
    auto ctx = new bm_context{.cb_fn = cb_fn, .args = args, .shard_id = shard_id};
    g_bs_mgr->free_channel(shard_id);
    SPDK_INFOLOG(blob_log, "blobpool stop in thread %lu, shard %u\n",
        utils::get_spdk_thread_id(), shard_id);
    close_unclaimed_blobs(ctx, 0);
	}else{
    cb_fn(args, 0);
  }
}

static void
_blobstore_fini(utils::context *ctx, uint32_t shard_id){
  SPDK_INFOLOG(blob_log, "blobstore fini, thread id %lu, shard %u\n",
      utils::get_spdk_thread_id(), core_sharded::get_core_sharded().this_shard_id());

  _blobstore_fini([shard_id](void *arg, int serror){
    utils::context *ctx = (utils::context *)arg;
    SPDK_INFOLOG(blob_log, "blobstore fini done in shard %u\n", shard_id);
    ctx->complete(serror);
  },
  ctx, shard_id);
}

void
blobstore_fini(bm_complete cb_fn, void* args){
  auto &shard = core_sharded::get_core_sharded();

  auto cur_thread = spdk_get_thread();
  auto shard_num = core_sharded::get_core_sharded().count();

  auto ctx = new utils::switch_core_context{.cb_fn = std::move(cb_fn), .arg = args, .thread = cur_thread, .serror = 0};
  utils::multi_complete *complete = new utils::multi_complete(shard_num, shard_num, utils::switch_core_func, ctx);

  for (uint32_t shard_id = 0; shard_id < shard_num; shard_id++){
    const auto rc = shard.invoke_on(shard_id, [complete, shard_id] {
        _blobstore_fini(complete, shard_id);
    });
    if (rc) complete->complete(rc);
  }
}
/*************** End of blobstore_fini ****************/
