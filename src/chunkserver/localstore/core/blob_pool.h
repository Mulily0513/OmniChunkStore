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

#include "localstore/core/blob_types.h"
#include "runtime/units.h"

#include <spdk/blob.h>
#include <spdk/log.h>
#include <spdk/string.h>
#include <spdk/thread.h>
#include <functional>
#include <vector>
#include <utility>

using pool_create_complete = std::function<void (void *arg, int objerrno)>;

class blob_pool;

struct pool_create_ctx {
  blob_pool* pool;

  pool_create_complete cb_fn;
  void* arg;

  free_xattr xattr;
  uint64_t idx;
  uint64_t max;
  int open_error = 0;
  omnistore_blob blob;
};

struct pool_delete_ctx {
  blob_pool* pool;

  pool_create_complete cb_fn;
  void* arg;

  omnistore_blob blob;
  int first_error = 0;
};
/**
 * 加速blob的申请。
 */
class blob_pool {
  static constexpr uint32_t cluster_size = 1_MB;
  static constexpr uint32_t blob_size = cluster_size * 4;
  static constexpr bool enabled = true;
  // Keep the dev free-blob pool small enough that mkfs/restart validation
  // does not spend minutes provisioning and replaying unused blobs.
  static constexpr uint32_t init_blob_num = 16;
  static constexpr uint32_t min_blob_num = 8;
  static constexpr uint64_t blob_pool_replenish_period_us = 5000; // 每隔 5ms poll一次
public:
  void set_blobstore(struct spdk_blob_store* bs) { _bs = bs; }

  void load_existing(omnistore_blob blob) {
      _blobs.push_back(blob);
  }

  bool has_free_blob() { return _blobs.size(); }

  omnistore_blob get() {
      if (!_blobs.size()) {
        SPDK_ERRLOG("blob_pool: illegal call get. pool have no free blob!\n");
        return {};
      }

      omnistore_blob ret = _blobs.back();
      _blobs.pop_back();
    //   SPDK_NOTICELOG("blob_pool: have %lu blob!\n", _blobs.size());
      return ret;
  }

  void put(omnistore_blob blob) {
      _blobs.push_back(blob);
    //   SPDK_NOTICELOG("blob_pool: put blob. pool size:%lu\n", _blobs.size());
  }

  void start(pool_create_complete cb_fn, void* arg)  {
      if (!enabled) {
          cb_fn(arg, 0);
          return;
      }
      SPDK_INFOLOG(blob_log, "blob_pool: start!\n");
      _blob_pool_replenish_poller = spdk_poller_register_named(
        blob_pool_replenish_poller, this, blob_pool_replenish_period_us, "blob_pool_replenish_poller");
      if (size() == 0) {
          allocate_blob(init_blob_num, std::move(cb_fn), arg);
          return;
      }

      if (need_alloc_blob()) {
          allocate_blob(min_blob_num - _blobs.size() + 50, std::move(cb_fn), arg);
          return;
      }

      cb_fn(arg, 0);
  }

  void stop(pool_create_complete cb_fn, void* arg) {
      if (_blob_pool_replenish_poller) {
          spdk_poller_unregister(&_blob_pool_replenish_poller);
      }
      if (!enabled) {
          cb_fn(arg, 0);
          return;
      }
      if (_working) {
          _stop = std::move(cb_fn);
          _stop_arg = arg;
          return;
      }
      close_blob(std::move(cb_fn), arg);
  }

  size_t size() { return _blobs.size(); }

private:
  void close_blob(pool_create_complete cb_fn, void* arg) {
      if (size() == 0) {
          cb_fn(arg, 0);
          return;
      }

      pool_delete_ctx* ctx = new pool_delete_ctx;
      ctx->pool = this;
      ctx->cb_fn = std::move(cb_fn);
      ctx->arg = arg;
      ctx->blob = get();

      spdk_blob_close(ctx->blob.blob, blob_close_only_complete, ctx);
  }

  static void blob_close_only_complete(void *arg, int bperrno) {
      pool_delete_ctx *ctx = (struct pool_delete_ctx *)arg;

      if (bperrno) {
          SPDK_ERRLOG("blob_pool: close failed:%s\n", spdk_strerror(bperrno));
          if (!ctx->first_error) ctx->first_error = bperrno;
      }

      if (ctx->pool->size()) {
        ctx->blob = ctx->pool->get();
        spdk_blob_close(ctx->blob.blob, blob_close_only_complete, ctx);
        return;
      }

      SPDK_NOTICELOG("blob_pool: close all success, keep free blobs for restart\n");
      ctx->cb_fn(ctx->arg, ctx->first_error);
      delete ctx;
      return;
  }

private:
  /**
   * 空闲blob数量小于 min_blob_num 时，尝试申请blob
   */
  static int blob_pool_replenish_poller(void *arg) {
      blob_pool* ctx = (blob_pool*)arg;
      if (!enabled) {
          return SPDK_POLLER_IDLE;
      }
      return ctx->maybe_alloc_blob() ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;
  }

  bool maybe_alloc_blob() {
      if (_working) { return false; }

      if (need_alloc_blob()) {
          uint64_t alloc_number = min_blob_num - _blobs.size() + 50;
          allocate_blob(alloc_number, [](void*, int){ }, nullptr);
          return true;
      }
      return false;
  }

  bool need_alloc_blob() { return _blobs.size() < min_blob_num; }

  void allocate_blob(uint64_t number, pool_create_complete cb_fn, void* arg) {
      if (_working) {
          cb_fn(arg, -EBUSY);
          return;
      }

      if (number == 0) {
          cb_fn(arg, 0);
          return;
      }

      _working = true;
      pool_create_ctx* ctx = new pool_create_ctx;

      ctx->pool = this;
      ctx->cb_fn = std::move(cb_fn);
      ctx->arg = arg;
      ctx->idx = 0;
      ctx->max = number;
      ctx->xattr = free_xattr();

      create_blob(ctx);
  }

  void create_blob(pool_create_ctx* ctx)  {
      struct spdk_blob_opts opts;

      spdk_blob_opts_init(&opts, sizeof(opts));
      opts.num_clusters = 4;
      opts.thin_provision = false;
      opts.use_extent_table = false;
      opts.xattrs.names = (char**)free_xattr::xattr_names;
      opts.xattrs.count = free_xattr::xattr_count;
      opts.xattrs.ctx = &(ctx->xattr);
      opts.xattrs.get_value = free_xattr::get_xattr_value;
      spdk_bs_create_blob_ext(_bs, &opts, create_blob_complete, ctx);
  }

  static void create_blob_complete(void *arg, spdk_blob_id blobid, int bperrno)  {
      pool_create_ctx *ctx = (struct pool_create_ctx *)arg;

      if (bperrno) {
          SPDK_ERRLOG("blob_pool: create failed:%s\n", spdk_strerror(bperrno));
          allocation_done(ctx, bperrno);
          return;
      }

      ctx->blob.blobid = blobid;
      spdk_bs_open_blob(ctx->pool->_bs, blobid, open_blob_complete, ctx);
  }

  static void open_blob_complete(void *arg, struct spdk_blob *blob, int bperrno)  {
      pool_create_ctx *ctx = (struct pool_create_ctx *)arg;

      if (bperrno) {
          SPDK_ERRLOG("blob_pool: open failed:%s\n", spdk_strerror(bperrno));
          ctx->open_error = bperrno;
          spdk_bs_delete_blob(ctx->pool->_bs, ctx->blob.blobid, [](void* arg, int rc) {
              auto* ctx = static_cast<pool_create_ctx*>(arg);
              if (rc) SPDK_ERRLOG("blob_pool: failed to reclaim unopened blob: %d\n", rc);
              allocation_done(ctx, ctx->open_error);
          }, ctx);
          return;
      }

      ctx->blob.blob = blob;
      ctx->pool->_blobs.push_back(std::exchange(ctx->blob, {}));

      ctx->idx++;
      if (ctx->idx < ctx->max && !ctx->pool->_stop) {
          ctx->pool->create_blob(ctx);
          return;
      }

      allocation_done(ctx, 0);
  }

  static void allocation_done(pool_create_ctx* ctx, int rc) {
      auto* pool = ctx->pool;
      pool->_working = false;
      auto stop = std::move(pool->_stop);
      auto* stop_arg = pool->_stop_arg;
      auto done = std::move(ctx->cb_fn);
      auto* arg = ctx->arg;
      delete ctx;
      done(arg, rc);
      if (stop) pool->close_blob(std::move(stop), stop_arg);
  }

private:
  struct spdk_blob_store* _bs = nullptr;
  std::vector<omnistore_blob>    _blobs;

  struct spdk_poller *_blob_pool_replenish_poller = nullptr;
  pool_create_complete _stop;
  void* _stop_arg = nullptr;
  bool                _working = false;
};
