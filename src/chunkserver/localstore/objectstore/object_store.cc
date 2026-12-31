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

#include "runtime/config/config.h"
#include "localstore/core/blob_manager.h"
#include "localstore/objectstore/object_types.h"
#include "object_store.h"
#include "localstore/core/blob_read.h"
#include "runtime/core_sharded.h"
#include "runtime/observability/io_metrics.h"

#include "runtime/utils.h"

#include <spdk/log.h>
#include <spdk/env.h>
#include <algorithm>
#include <functional>

SPDK_LOG_REGISTER_COMPONENT(object_store)

struct blob_rw_ctx {
  bool is_read;
  bool size_persisted{false};
  bool created{false};
  object_store* mgr;
  struct spdk_blob* blob;
  struct spdk_io_channel* channel;
  struct spdk_blob_store* bs{nullptr};
  spdk_blob_id blobid{0};
  uint32_t persisted_size{0};
  uint32_t pending_size{0};
  std::optional<uint32_t> snapshot_size;
  int original_error{0};

  // 读写参数列表
  std::string object_name;
  uint64_t offset;
  char*    buf;
  uint64_t len;
  uint64_t submit_tick;
  uint64_t data_done_tick{0};
  object_rw_complete cb_fn;
  void*    arg;

  // 非对齐时，会用到这些变量
  bool     is_aligned;
  uint64_t start_lba;
  uint64_t num_lba;
  char*    pin_buf;
  uint32_t blocklen;
};

struct blob_create_ctx {
  bool     is_read;
  bool     padded_write;
  char*    buf;
  uint64_t offset;
  uint64_t len;
  std::string  object_name;
  // create之后，然后调用open时使用
  spdk_blob_id blobid;
  struct object_store* mgr;
  object_rw_complete cb_fn;
  void*              arg;
  uint32_t shard_id;
  std::string pg;
  blob_type type;
  omnistore_blob blob;
  object_xattr xattr;
  std::optional<uint32_t> snapshot_size;
  uint64_t create_submit_tick{0};
  uint64_t create_done_tick{0};
  uint64_t initial_metadata_submit_tick{0};
};

struct blob_stop_ctx {
  object_store::container table;
  object_store::iterator  it;
  spdk_blob_store*        bs;
  object_rw_complete      cb_fn;
  void*                   arg;
};

struct snap_create_ctx {
  std::string        object_name;
  std::string        snap_name;
  object_rw_complete cb_fn;
  void*              arg;

  object_store::snap       snap;
  object_store::container* hashtable;
  object_snap_xattr xattr;
};

struct snap_delete_ctx {
  std::string        object_name;
  std::string        snap_name;
  object_rw_complete cb_fn;
  void*              arg;

  spdk_blob_id             blob_id;
  object_store::container* hashtable;
};

struct recover_create_ctx {
  std::string        object_name;
  object_rw_complete cb_fn;
  void*              arg;

  spdk_blob_store*         bs;
  object_store::container* hashtable;
  object_recover_xattr xattr;
};

//读取快照时函数的上下文状态
struct recover_delete_ctx {
  std::string        object_name;
  object_rw_complete cb_fn;
  void*              arg;

  spdk_blob_store*         bs;
  omnistore_blob    blob;
  object_store::container* hashtable;
};

struct recover_read_ctx {
  std::string        object_name;
  object_rw_complete cb_fn;
  void*              arg;
};

struct object_delete_ctx {
  std::string object_name;
  object_rw_complete cb_fn;
  void* arg;

  spdk_blob_store* bs;
  omnistore_blob blob;
  object_store::container* hashtable;
  uint64_t submit_tick{0};
  int delete_error{};
};

static void observe_delete_backend(const object_delete_ctx* ctx, int result) {
  if (ctx == nullptr || ctx->submit_tick == 0 || spdk_get_ticks_hz() == 0) {
    return;
  }
  const auto elapsed_us = (spdk_get_ticks() - ctx->submit_tick) * SPDK_SEC_TO_USEC /
    spdk_get_ticks_hz();
  observability::observe_stage("delete", "backend_io", elapsed_us, result);
}

static uint64_t elapsed_us_since(const uint64_t start_tick) {
  if (start_tick == 0 || spdk_get_ticks_hz() == 0) {
    return 0;
  }
  return (spdk_get_ticks() - start_tick) * SPDK_SEC_TO_USEC / spdk_get_ticks_hz();
}

void object_store::write(std::string object_name,
                      uint64_t offset, char* buf, uint64_t len,
                      object_rw_complete cb_fn, void* arg)
{
    readwrite(std::move(object_name), offset, buf, len, cb_fn, arg, 0);
}

void object_store::install_snapshot(std::string object_name, char* buf, uint32_t logical_size,
                                    object_rw_complete cb_fn, void* arg) {
  if (!buf || logical_size > blob_size) {
    cb_fn(arg, -EINVAL);
    return;
  }
  auto it = table.find(object_name);
  if (it == table.end() || !it->second.origin.blob || !it->second.origin.blobid) {
    create_blob(std::move(object_name), 0, buf, blob_size, std::move(cb_fn), arg,
                false, false, {}, logical_size);
    return;
  }
  blob_readwrite(this, it->second.origin.blob, channel, std::move(object_name), 0, buf, blob_size,
                 std::move(cb_fn), arg, false, false, 0, false, false, logical_size);
}

void object_store::write_staged(std::string object_name, char* buf, uint64_t len,
                                object_rw_complete cb_fn, void* arg, std::string_view staging_id) {
  if (len == 0 || len > blob_size) { cb_fn(arg, -EINVAL); return; }
  auto it = table.find(object_name);
  omnistore_blob blob;
  bool pooled = false;
  const auto shard_id = core_sharded::get_core_sharded().this_shard_id();
  auto& pool = global_blob_pool(shard_id);
  if (it != table.end() && it->second.origin.blob != nullptr &&
      it->second.origin.blobid != 0) {
    blob = it->second.origin;
  } else if (pool.has_free_blob()) {
    pooled = true;
    blob = pool.get();
    observability::observe_stage("write", "blob_pool_hit", 0, 0);
  } else {
    // Preserve the fully allocated create/open path when the pool is empty.
    create_blob(std::move(object_name), 0, buf, len, std::move(cb_fn), arg, false, true, staging_id);
    return;
  }

  const auto started = spdk_get_ticks();
  object_xattr xattr{.shard_id = shard_id, .pg = pg, .obj_name = object_name,
                     .logical_size = static_cast<uint32_t>(len), .staging_id = std::string(staging_id)};
  int rc = xattr.blob_set_xattr(blob.blob);
  observability::observe_stage("write", "metadata_staged", elapsed_us_since(started), rc);
  if (rc) {
    if (pooled) pool.put(blob);
    cb_fn(arg, rc);
    return;
  }
  if (pooled) {
    it = table.try_emplace(object_name).first;
    it->second.origin = blob;
  }
  it->second.logical_size = static_cast<uint32_t>(len);
  blob_readwrite(this, blob.blob, channel, std::move(object_name), 0, buf, len,
                 std::move(cb_fn), arg, false, false, 0, false, true);
}

bool object_store::stat_size(const std::string& object_name, uint32_t* size) const {
  if (!size) {
    return false;
  }

  auto it = table.find(object_name);
  if (it == table.end() || it->second.origin.blobid == 0 || it->second.origin.blob == nullptr) {
    return false;
  }

  *size = it->second.logical_size;
  return true;
}

void object_store::update_size(const std::string& object_name, uint64_t end_offset) {
  auto it = table.find(object_name);
  if (it == table.end() || it->second.origin.blobid == 0 || it->second.origin.blob == nullptr) {
    return;
  }

  const auto bounded_size = std::min<uint64_t>(end_offset, blob_size);
  it->second.logical_size = std::max<uint32_t>(
    it->second.logical_size,
    static_cast<uint32_t>(bounded_size));
}

std::vector<object_store::object_info> object_store::list_objects(
    const std::string& prefix,
    const std::string& marker,
    const uint32_t limit,
    bool* has_more) const {
  std::vector<object_info> objects;

  if (has_more) {
    *has_more = false;
  }
  if (limit == 0) {
    return objects;
  }

  objects.reserve(std::min<size_t>(table.size(), limit));
  for (const auto& [name, object] : table) {
    if (object.origin.blobid == 0 || object.origin.blob == nullptr ||
        (!prefix.empty() && name.compare(0, prefix.size(), prefix) != 0) ||
        (!marker.empty() && name <= marker)) {
      continue;
    }
    objects.push_back(object_info{.object_name = name, .size = object.logical_size});
  }

  std::sort(objects.begin(), objects.end(), [](const object_info& lhs, const object_info& rhs) {
    return lhs.object_name < rhs.object_name;
  });
  if (objects.size() > limit) {
    if (has_more) {
      *has_more = true;
    }
    objects.resize(limit);
  }
  return objects;
}

void object_store::read(std::string object_name,
                     uint64_t offset, char* buf, uint64_t len,
                     object_rw_complete cb_fn, void* arg)
{
    readwrite(std::move(object_name), offset, buf, len, cb_fn, arg, 1);
}

void object_store::delete_object(std::string object_name,
                                 object_rw_complete cb_fn, void* arg)
{
  auto it = table.find(object_name);
  struct object_delete_ctx* ctx;

  if (it == table.end() || it->second.origin.blobid == 0 ||
      it->second.origin.blob == nullptr) {
    cb_fn(arg, 0);
    return;
  }

  ctx = new object_delete_ctx();
  ctx->object_name = object_name;
  ctx->cb_fn = cb_fn;
  ctx->arg = arg;
  ctx->bs = bs;
  ctx->blob = it->second.origin;
  ctx->hashtable = &table;
  ctx->submit_tick = spdk_get_ticks();

  spdk_blob_close(ctx->blob.blob, delete_close_complete, ctx);
}

void object_store::snap_create(std::map<std::string, xattr_val_type>& xattr, std::string object_name,
        std::string snap_name, object_rw_complete cb_fn, void* arg) {
  struct snap_create_ctx* ctx;
  auto it = table.find(object_name);
  if (it == table.end()) {
    SPDK_ERRLOG("object_name:%s doesn't exist.\n", object_name.c_str());
    cb_fn(arg, -EINVAL);
    return;
  }

  ctx = new snap_create_ctx();
  ctx->object_name = object_name;
  ctx->snap_name = snap_name;
  ctx->cb_fn = cb_fn;
  ctx->arg = arg;
  ctx->hashtable = &table;

  // note: 现在pg的保存在object_store中了，不需要每次都传进来了
  uint32_t shard_id = core_sharded::get_core_sharded().this_shard_id();
  ctx->xattr = object_snap_xattr{.shard_id = shard_id, .pg = pg, .obj_name = object_name, .snap_name = snap_name};

  //调用spdk的spdk_bs_create_snapshot函数，创建快照，并通过snap_done返回创建的结果。
  struct spdk_blob_xattr_opts snapshot_xattrs;
  snapshot_xattrs.names = (char**)object_snap_xattr::xattr_names;
  snapshot_xattrs.count = object_snap_xattr::xattr_count;
  snapshot_xattrs.ctx = &(ctx->xattr);
  snapshot_xattrs.get_value = object_snap_xattr::get_xattr_value;

  // SPDK_NOTICELOG("object:%s snap:%s create\n", object_name.c_str(), snap_name.c_str());
  spdk_bs_create_snapshot(bs, it->second.origin.blobid, &snapshot_xattrs, snap_create_complete, ctx);
}

void object_store::snap_create_complete(void *arg, spdk_blob_id snap_id, int objerrno) {
  struct snap_create_ctx *ctx = (struct snap_create_ctx*)arg;
  if (objerrno) {
    SPDK_ERRLOG("object_name:%s snap_name:%s create failed:%s\n", ctx->object_name.c_str(), ctx->snap_name.c_str(), spdk_strerror(objerrno));
    ctx->cb_fn(ctx->arg, objerrno);
    delete ctx;
    return;
  }

  auto it = ctx->hashtable->find(ctx->object_name);
  if (it == ctx->hashtable->end()) {
    SPDK_ERRLOG("object_name:%s doesn't exist.\n", ctx->object_name.c_str());
    ctx->cb_fn(ctx->arg, -EINVAL);
    delete ctx;
    return;
  }

  ctx->snap.snap_blob.blobid = snap_id;
  ctx->snap.snap_blob.blob = nullptr;
  ctx->snap.snap_name = ctx->snap_name;
  it->second.snap_list.emplace_back(std::move(ctx->snap));
  // SPDK_NOTICELOG("object:%s snap:%s added, snap size:%lu\n",
  //     ctx->object_name.c_str(), ctx->snap_name.c_str(), it->second.snap_list.size());

  SPDK_DEBUGLOG(object_store, "object_name:%s snap_name:%s snapshot added.\n", ctx->object_name.c_str(), ctx->snap_name.c_str());
  ctx->cb_fn(ctx->arg, 0);
  delete ctx;
  return;
}

void object_store::snap_delete(std::string object_name, std::string snap_name, object_rw_complete cb_fn, void *arg) {
  struct snap_delete_ctx* ctx;
  spdk_blob_id del_blobid = 0;
  auto it = table.find(object_name);
  if (it == table.end()) {
    SPDK_ERRLOG("object_name:%s doesn't exist.\n", object_name.c_str());
    cb_fn(arg, -EINVAL);
    return;
  }

  // 遍历snap_list，从中查找对应名字的snap
  auto& object = it->second;
  auto begin = object.snap_list.begin();
  auto end = object.snap_list.end();
  for (; begin != end ; ++begin) {
    if (begin->snap_name == snap_name) {
      del_blobid = begin->snap_blob.blobid;
      break;
    }
  }
  if (!del_blobid) {
      SPDK_ERRLOG("object_name:%s snap_name:%s not found.\n", object_name.c_str(), snap_name.c_str());
      cb_fn(arg, -EINVAL);
      return;
  }

  ctx = new snap_delete_ctx();
  ctx->object_name = object_name;
  ctx->snap_name = snap_name;
  ctx->cb_fn = cb_fn;
  ctx->arg = arg;
  ctx->hashtable = &table;
  ctx->blob_id = del_blobid;
  // snap默认是关闭的，直接delete即可

  // SPDK_NOTICELOG("object:%s snap:%s delete blob_id:%lu\n", object_name.c_str(), snap_name.c_str(), del_blobid);
  spdk_bs_delete_blob(bs, ctx->blob_id, snap_delete_complete, ctx);
}

void object_store::snap_delete_complete(void *arg, int objerrno) {
  struct snap_delete_ctx* ctx = (struct snap_delete_ctx*)arg;
  if (objerrno) {
    SPDK_ERRLOG("object_name:%s snap_name:%s delete failed:%s\n", ctx->object_name.c_str(), ctx->snap_name.c_str(), spdk_strerror(objerrno));
    ctx->cb_fn(ctx->arg, objerrno);
    delete ctx;
    return ;
  }

  auto object = ctx->hashtable->find(ctx->object_name);
  if (object != ctx->hashtable->end()) {
    object->second.snap_list.remove_if([ctx](const auto& snap) {
        return snap.snap_blob.blobid == ctx->blob_id;
    });
  }
  SPDK_DEBUGLOG(object_store, "object_name:%s snap_name:%s deleted.\n", ctx->object_name.c_str(), ctx->snap_name.c_str());
  ctx->cb_fn(ctx->arg, 0);
  delete ctx;
  return;
}
/************************************************************************************************************************************/
void object_store::recovery_create(std::map<std::string, xattr_val_type>& xattr, std::string object_name, object_rw_complete cb_fn, void* arg) {
  struct recover_create_ctx* ctx;
  auto it = table.find(object_name);
  if (it == table.end()) {
    SPDK_ERRLOG("object_name:%s doesn't exist.\n", object_name.c_str());
    cb_fn(arg, -EINVAL);
    return;
  }

  ctx = new recover_create_ctx();
  ctx->object_name = object_name;
  ctx->cb_fn = cb_fn;
  ctx->arg = arg;
  ctx->bs = bs;
  ctx->hashtable = &table;
  uint32_t shard_id = core_sharded::get_core_sharded().this_shard_id();
  ctx->xattr = object_recover_xattr{.shard_id = shard_id, .pg = pg, .obj_name = object_name};

  struct spdk_blob_xattr_opts recovery_xattrs;
  recovery_xattrs.names = (char**)object_recover_xattr::xattr_names;
  recovery_xattrs.count = object_recover_xattr::xattr_count;
  recovery_xattrs.ctx = &(ctx->xattr);
  recovery_xattrs.get_value = object_recover_xattr::get_xattr_value;
  // SPDK_NOTICELOG("object:%s recovery create, origin id:%lx\n", ctx->object_name.c_str(), it->second.origin.blobid);
  spdk_bs_create_snapshot(bs, it->second.origin.blobid, &recovery_xattrs, recovery_create_complete, ctx);
}

void object_store::recovery_create_complete(void *arg, spdk_blob_id blob_id, int objerrno) {
  struct recover_create_ctx *ctx = (struct recover_create_ctx*)arg;
  if (objerrno) {
    SPDK_ERRLOG("object_name:%s recovery snapshot create failed:%s\n", ctx->object_name.c_str(), spdk_strerror(objerrno));
    ctx->cb_fn(ctx->arg, objerrno);
    delete ctx;
    return;
  }

  auto it = ctx->hashtable->find(ctx->object_name);
  if (it == ctx->hashtable->end()) {
    SPDK_ERRLOG("object_name:%s doesn't exist.\n", ctx->object_name.c_str());
    ctx->cb_fn(ctx->arg, -EINVAL);
    delete ctx;
    return;
  }

  auto &object = it->second;
  object.recover.blob = nullptr;
  object.recover.blobid = blob_id;
  // SPDK_NOTICELOG("object:%s recovery open, blob_id:%lx\n", ctx->object_name.c_str(), blob_id);
  SPDK_DEBUGLOG(object_store, "object_name:%s recovery snapshot created.\n", ctx->object_name.c_str());
  spdk_bs_open_blob(ctx->bs, object.recover.blobid, recovery_open_complete, ctx);;
}

void object_store::recovery_open_complete(void *arg, struct spdk_blob *blob, int objerrno) {
  struct recover_create_ctx *ctx = (struct recover_create_ctx*)arg;
  if (objerrno) {
    SPDK_ERRLOG("object_name:%s recovery snapshot open failed:%s\n", ctx->object_name.c_str(), spdk_strerror(objerrno));
    ctx->cb_fn(ctx->arg, objerrno);
    delete ctx;
    return;
  }

  auto it = ctx->hashtable->find(ctx->object_name);
  if (it == ctx->hashtable->end()) {
    SPDK_ERRLOG("object_name:%s doesn't exist.\n", ctx->object_name.c_str());
    ctx->cb_fn(ctx->arg, -EINVAL);
    delete ctx;
    return;
  }

  auto &object = it->second;
  object.recover.blob = blob;
  // SPDK_NOTICELOG("object_name:%s, blob_id:%lx blob:%p.\n", ctx->object_name.c_str(), object.recover.blobid, object.recover.blob);
  SPDK_DEBUGLOG(object_store, "object_name:%s recovery snapshot opened.\n", ctx->object_name.c_str());
  ctx->cb_fn(ctx->arg, 0);
  delete ctx;
}

/*******************************************************************************************************************/

void object_store::recovery_delete(std::string object_name, object_rw_complete cb_fn, void *arg) {
  struct recover_delete_ctx* ctx;
  auto it = table.find(object_name);
  if (it == table.end()) {
    SPDK_ERRLOG("object_name:%s doesn't exist.\n", object_name.c_str());
    cb_fn(arg, -EINVAL);
    return;
  }

  ctx = new recover_delete_ctx();
  ctx->cb_fn = cb_fn;
  ctx->arg = arg;
  ctx->object_name = object_name;
  ctx->hashtable = &table;
  ctx->bs = bs;
  ctx->blob = it->second.recover;
  spdk_blob_close(ctx->blob.blob, recovery_close_complete, ctx);
}

void object_store::recovery_close_complete(void *arg, int objerrno) {
  struct recover_delete_ctx* ctx = (struct recover_delete_ctx*)arg;
  if (objerrno) {
    SPDK_ERRLOG("object_name:%s recovery snapshot close failed:%s\n", ctx->object_name.c_str(), spdk_strerror(objerrno));
    ctx->cb_fn(ctx->arg, objerrno);
    delete ctx;
    return;
  }

  auto it = ctx->hashtable->find(ctx->object_name);
  if (it == ctx->hashtable->end()) {
    SPDK_ERRLOG("object_name:%s doesn't exist.\n", ctx->object_name.c_str());
    ctx->cb_fn(ctx->arg, -EINVAL);
    delete ctx;
    return;
  }

  it->second.recover.blob = nullptr;
  // SPDK_NOTICELOG("object:%s recovery closed.\n", ctx->object_name.c_str());
  spdk_bs_delete_blob(ctx->bs, ctx->blob.blobid, recovery_delete_complete, ctx);
}

void object_store::recovery_delete_complete(void *arg, int objerrno) {
  struct recover_delete_ctx* ctx = (struct recover_delete_ctx*)arg;
  if (objerrno) {
    SPDK_ERRLOG("object_name:%s recovery snapshot delete failed:%s\n", ctx->object_name.c_str(), spdk_strerror(objerrno));
    ctx->cb_fn(ctx->arg, objerrno);
    delete ctx;
    return;
  }

  auto it = ctx->hashtable->find(ctx->object_name);
  if (it == ctx->hashtable->end()) {
    SPDK_ERRLOG("object_name:%s doesn't exist.\n", ctx->object_name.c_str());
    ctx->cb_fn(ctx->arg, -EINVAL);
    delete ctx;
    return;
  }

  it->second.recover.blobid = 0;
  // SPDK_NOTICELOG("object:%s recovery deleted.\n", ctx->object_name.c_str());
  SPDK_DEBUGLOG(object_store, "object_name:%s recovery snapshot opened.\n", ctx->object_name.c_str());
  ctx->cb_fn(ctx->arg, 0);
  delete ctx;
}

/***************************************************************************************************/

void object_store::recovery_read(std::string object_name, char *buf, object_rw_complete cb_fn, void *arg) {
  struct recover_read_ctx* ctx;
  auto it = table.find(object_name);
  if (it == table.end()) {
    SPDK_ERRLOG("object_name:%s doesn't exist.\n", object_name.c_str());
    cb_fn(arg, -EINVAL);
    return;
  }

  auto& recovery_snap = it->second.recover;
  if (recovery_snap.blobid == 0 || recovery_snap.blob == nullptr) {
    SPDK_ERRLOG("object_name:%s invalid recovery snapshot. blob_id:%lu blob:%p.\n",
        object_name.c_str(), recovery_snap.blobid, recovery_snap.blob);
    cb_fn(arg, -EINVAL);
    return;
  }

  ctx = new recover_read_ctx();
  ctx->cb_fn = cb_fn;
  ctx->arg = arg;
  ctx->object_name = object_name;
  // SPDK_NOTICELOG("object_name:%s blob_id:%lx blob:%p.\n", object_name.c_str(), recovery_snap.blobid, recovery_snap.blob);
  spdk_blob_io_read(recovery_snap.blob, channel, buf, 0, object_store::blob_size / object_store::unit_size, recovery_read_complete, ctx);
}

void object_store::recovery_read_complete(void *arg, int objerrno) {
  struct recover_read_ctx* ctx = (struct recover_read_ctx*)arg;
  if (objerrno) {
    SPDK_ERRLOG("object_name:%s recovery snapshot read failed:%s\n", ctx->object_name.c_str(), spdk_strerror(objerrno));
    ctx->cb_fn(ctx->arg, objerrno);
    delete ctx;
    return;
  }

  ctx->cb_fn(ctx->arg, 0);
  delete ctx;
}

void object_store::delete_close_complete(void *arg, int objerrno) {
  struct object_delete_ctx* ctx = (struct object_delete_ctx*)arg;
  if (objerrno) {
    observe_delete_backend(ctx, objerrno);
    SPDK_ERRLOG("object_name:%s close failed:%s\n",
        ctx->object_name.c_str(), spdk_strerror(objerrno));
    ctx->cb_fn(ctx->arg, objerrno);
    delete ctx;
    return;
  }

  auto it = ctx->hashtable->find(ctx->object_name);
  if (it == ctx->hashtable->end()) {
    observe_delete_backend(ctx, -ENOENT);
    ctx->cb_fn(ctx->arg, -ENOENT);
    delete ctx;
    return;
  }

  it->second.origin.blob = nullptr;
  spdk_bs_delete_blob(ctx->bs, ctx->blob.blobid, delete_complete, ctx);
}

void object_store::delete_complete(void *arg, int objerrno) {
  struct object_delete_ctx* ctx = (struct object_delete_ctx*)arg;
  observe_delete_backend(ctx, objerrno);
  if (objerrno) {
    SPDK_ERRLOG("object_name:%s delete failed:%s\n",
        ctx->object_name.c_str(), spdk_strerror(objerrno));
    ctx->delete_error = objerrno;
    spdk_bs_open_blob(ctx->bs, ctx->blob.blobid, [](void* arg, spdk_blob* blob, int rc) {
      std::unique_ptr<object_delete_ctx> ctx(static_cast<object_delete_ctx*>(arg));
      auto it = ctx->hashtable->find(ctx->object_name);
      if (!rc && it != ctx->hashtable->end()) it->second.origin.blob = blob;
      ctx->cb_fn(ctx->arg, rc ? rc : ctx->delete_error);
    }, ctx);
    return;
  }

  auto it = ctx->hashtable->find(ctx->object_name);
  if (it != ctx->hashtable->end()) {
    it->second.origin.blobid = 0;
    if (it->second.recover.blobid == 0 && it->second.snap_list.empty()) {
      ctx->hashtable->erase(it);
    }
  }

  ctx->cb_fn(ctx->arg, 0);
  delete ctx;
}

void object_store::readwrite(std::string object_name,
                     uint64_t offset, char* buf, uint64_t len,
                     object_rw_complete cb_fn, void* arg, bool is_read)
{
  SPDK_DEBUGLOG(object_store, "object %s offset:%lu len:%lu\n", object_name.c_str(), offset, len);
  if (offset > blob_size || len > blob_size - offset)
  {
    SPDK_DEBUGLOG(object_store, "object %s offset:%lu len:%lu beyond blob size %u\n",
                        object_name.c_str(), offset, len, blob_size);
    cb_fn(arg, -EINVAL);
    return;
  }

  // A zero-length operation has no LBA range.  Complete it without entering
  // get_page_parameters(), which computes end_lba from len - 1.
  if (len == 0) {
    cb_fn(arg, 0);
    return;
  }

    auto it = table.find(object_name);
    if (it != table.end() && it->second.origin.blob != nullptr &&
        it->second.origin.blobid != 0) {
      SPDK_DEBUGLOG(object_store, "object %s found, blob id:%" PRIu64 "\n", object_name.c_str(), it->second.origin.blobid);
      blob_readwrite(this, it->second.origin.blob, channel, object_name, offset, buf, len, cb_fn, arg, is_read);
    } else if (is_read) {
      SPDK_DEBUGLOG(object_store, "object %s not found for read\n", object_name.c_str());
      cb_fn(arg, -ENOENT);
    } else {
      SPDK_DEBUGLOG(object_store, "object %s not found\n", object_name.c_str());
      create_blob(std::move(object_name), offset, buf, len, cb_fn, arg, is_read);
    }
}

void object_store::create_blob(std::string object_name,
                     uint64_t offset, char* buf, uint64_t len,
                     object_rw_complete cb_fn, void* arg, bool is_read, bool padded_write,
                     std::string_view staging_id, std::optional<uint32_t> snapshot_size)
{
  struct blob_create_ctx *ctx = new blob_create_ctx();
  ctx->snapshot_size = snapshot_size;
  ctx->is_read = is_read;
  ctx->padded_write = padded_write;
  ctx->mgr = this;
  ctx->object_name = object_name;
  ctx->offset = offset;
  ctx->buf = buf;
  ctx->len = len;
  ctx->cb_fn = cb_fn;
  ctx->arg = arg;
  uint32_t shard_id = core_sharded::get_core_sharded().this_shard_id();
  ctx->shard_id = shard_id;
  ctx->xattr = object_xattr{.shard_id = shard_id, .pg = pg, .obj_name = object_name, .staging_id = std::string(staging_id)};
  if (!is_read) {
      const auto end_offset = std::min<uint64_t>(offset + len, object_store::blob_size);
      ctx->xattr.logical_size = snapshot_size.value_or(static_cast<uint32_t>(end_offset));
  }

  // Reuse a precreated 4 MiB blob when one is available. The blob pool is
  // replay-safe: free blobs are kept open during restart discovery and moved
  // back into the pool before requests are accepted.
  if (global_blob_pool(shard_id).has_free_blob()) {
      observability::observe_stage("write", "blob_pool_hit", 0, 0);
      SPDK_DEBUGLOG(object_store, "[test] object get blob from pool.\n");
      auto blob = global_blob_pool(shard_id).get();

      int rc = ctx->xattr.blob_set_xattr(blob.blob);
      if (rc) {
          global_blob_pool(shard_id).put(blob);
          ctx->cb_fn(ctx->arg, rc);
          delete ctx;
          return;
      }
      ctx->blob = blob;
      ctx->initial_metadata_submit_tick = spdk_get_ticks();
      spdk_blob_sync_md(blob.blob, sync_md_done, ctx);
  } else {
      observability::observe_stage("write", "blob_pool_miss", 0, 0);
      SPDK_DEBUGLOG(object_store, "[test] object get blob from create. type:%s pg:%s name:%s\n",
          type_string(ctx->xattr.type).c_str(), ctx->xattr.pg.c_str(), ctx->xattr.obj_name.c_str());
      struct spdk_blob_opts opts;

      spdk_blob_opts_init(&opts, sizeof(opts));
      opts.num_clusters = object_store::blob_cluster;
      opts.thin_provision = false;
      opts.use_extent_table = false;
      opts.xattrs.count = ctx->xattr.attribute_count();
      opts.xattrs.names = (char**)object_xattr::xattr_names;
      opts.xattrs.ctx = &(ctx->xattr);
      opts.xattrs.get_value = object_xattr::get_xattr_value; // 异步操作，create结束后自动 set xattr
      ctx->create_submit_tick = spdk_get_ticks();
      spdk_bs_create_blob_ext(bs, &opts, create_done, ctx);
  }
}

void object_store::sync_md_done(void *arg, int bserrno) {
    struct blob_create_ctx* ctx = (struct blob_create_ctx*)arg;
    // Separate binding a pooled blob's name/size from its subsequent data I/O.
    observability::observe_stage("write", "initial_metadata_sync",
        elapsed_us_since(ctx->initial_metadata_submit_tick), bserrno);

    if (bserrno) {
        SPDK_ERRLOG("sync md failed:%s\n", spdk_strerror(bserrno));
        ctx->cb_fn(ctx->arg, bserrno);
        delete ctx;
        return;
    }

    SPDK_DEBUGLOG(object_store, "sync md in core %u\n", ctx->shard_id);
    // 同步完md，先把blob放进map，然后执行读写
    struct object_store::object obj;
    obj.origin = ctx->blob;
    // Keep the name alive for the I/O context. Moving it into the table first
    // leaves ctx->object_name empty and skips the logical-size update in
    // rw_done for the first write to a newly created object.
    ctx->mgr->table.emplace(ctx->object_name, std::move(obj));

    // The pool path has already persisted the object's xattrs before the data
    // write starts. Tell rw_done that the logical size is durable so it does
    // not issue a second metadata sync for every newly allocated object.
    blob_readwrite(ctx->mgr, ctx->blob.blob, ctx->mgr->channel, ctx->object_name, ctx->offset, ctx->buf, ctx->len,
                  ctx->cb_fn, ctx->arg, ctx->is_read, !ctx->is_read,
                  ctx->xattr.logical_size, false, ctx->padded_write, ctx->snapshot_size);
    delete ctx;
}

/**
 * 下面都是static函数，因为c++的成员函数隐含的第一个参数是this指针，
 * 要传递给c语言的函数指针，需要写为static成员函数，或者非成员函数
 */
void object_store::blob_readwrite(object_store* mgr,
                       struct spdk_blob *blob, struct spdk_io_channel * channel,
                       std::string object_name, uint64_t offset, char* buf, uint64_t len,
                       object_rw_complete cb_fn, void* arg, bool is_read,
                       bool size_persisted, uint32_t persisted_size, bool created, bool padded_write,
                       std::optional<uint32_t> snapshot_size)
{
  struct blob_rw_ctx* ctx;
  uint64_t start_lba, num_lba, pin_buf_length;
	uint32_t lba_size;

  ctx = new blob_rw_ctx;
  ctx->pin_buf = nullptr;
  ctx->is_read = is_read;
  ctx->size_persisted = size_persisted;
  ctx->created = created;
  ctx->mgr = mgr;
  ctx->blob = blob;
  ctx->bs = mgr ? mgr->bs : nullptr;
  ctx->blobid = blob ? spdk_blob_get_id(blob) : 0;
  ctx->persisted_size = persisted_size;
  ctx->snapshot_size = snapshot_size;

  ctx->object_name = std::move(object_name);
  ctx->offset = offset;
  ctx->buf = buf;
  ctx->len = len;
  ctx->submit_tick = spdk_get_ticks();
  ctx->cb_fn = cb_fn;
  ctx->arg = arg;

  get_page_parameters(offset, len, &start_lba, &lba_size, &num_lba);
  pin_buf_length = num_lba * lba_size;

  if (padded_write || is_lba_aligned(offset, len)) {
    SPDK_DEBUGLOG(object_store, "aligned offset:%lu len:%lu\n", offset, len);
    ctx->is_aligned = true;
    SPDK_DEBUGLOG(object_store,
      "object_store submit %s object %s offset %lu len %lu lba %lu num_lba %lu core %u\n",
      is_read ? "read" : "write",
      ctx->object_name.c_str(),
      offset,
      len,
      start_lba,
      num_lba,
      core_sharded::get_core_sharded().this_shard_id());
    const auto backend_submit_started_at = std::chrono::steady_clock::now();
    if (!is_read)
    {
      spdk_blob_io_write(blob, channel, buf, start_lba, num_lba, rw_done, ctx);
    }
    else
    {
      localstore::read_blob_clusters(blob, channel, buf, start_lba, num_lba,
          spdk_bs_get_cluster_size(mgr->bs) / spdk_bs_get_io_unit_size(mgr->bs),
          spdk_bs_get_io_unit_size(mgr->bs), rw_done, ctx);
    }
    observability::observe_stage(
      is_read ? "read" : "write", "backend_submit",
      std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - backend_submit_started_at).count(),
      0);
  } else {
    SPDK_DEBUGLOG(object_store, "not aligned offset:%lu len:%lu\n", offset, len);
    ctx->is_aligned = false;
    ctx->blob = blob;
    ctx->channel = channel;

    ctx->start_lba = start_lba;
    ctx->num_lba = num_lba;
    uint32_t lcore = spdk_env_get_current_core();
    uint32_t sockid = spdk_env_get_socket_id(lcore);
    ctx->pin_buf = (char *)spdk_malloc(pin_buf_length, lba_size, NULL,
                                       sockid, SPDK_MALLOC_DMA);
    if (!ctx->pin_buf) {
      rw_done(ctx, -ENOMEM);
      return;
    }
    ctx->blocklen = lba_size;
    SPDK_DEBUGLOG(object_store,
      "object_store submit staged %s object %s offset %lu len %lu lba %lu num_lba %lu core %u\n",
      is_read ? "read" : "write",
      ctx->object_name.c_str(),
      offset,
      len,
      start_lba,
      num_lba,
      core_sharded::get_core_sharded().this_shard_id());

    const auto backend_submit_started_at = std::chrono::steady_clock::now();
    localstore::read_blob_clusters(blob, channel, ctx->pin_buf, start_lba, num_lba,
        spdk_bs_get_cluster_size(mgr->bs) / spdk_bs_get_io_unit_size(mgr->bs),
        spdk_bs_get_io_unit_size(mgr->bs), read_done, ctx);
    observability::observe_stage(
      is_read ? "read" : "write", "backend_submit",
      std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - backend_submit_started_at).count(),
      0);
  }
}

static void complete_blob_rw(blob_rw_ctx* ctx, const int objerrno) {
  if (!ctx) {
    return;
  }

  auto dur_ticks = spdk_get_ticks() - ctx->submit_tick;
  auto dur_us = spdk_get_ticks_hz() == 0 ? 0 : (dur_ticks * SPDK_SEC_TO_USEC) / spdk_get_ticks_hz();
  auto data_us = uint64_t{0};
  auto metadata_us = uint64_t{0};
  if (ctx->data_done_tick != 0 && spdk_get_ticks_hz() != 0) {
    const auto data_ticks = ctx->data_done_tick - ctx->submit_tick;
    data_us = (data_ticks * SPDK_SEC_TO_USEC) / spdk_get_ticks_hz();
    metadata_us = dur_us >= data_us ? dur_us - data_us : 0;
  }

  observability::observe_stage(
    ctx->is_read ? "read" : "write",
    "backend_io",
    data_us != 0 ? data_us : dur_us,
    objerrno);
  observability::observe_object_stage(ctx->is_read ? "read" : "write", "backend_io",
    ctx->len, data_us != 0 ? data_us : dur_us, objerrno);
  if (metadata_us != 0) {
    observability::observe_stage(
      ctx->is_read ? "read" : "write", "metadata_sync", metadata_us, objerrno);
  }

  if (objerrno) {
    if (ctx->mgr == nullptr || ctx->mgr->should_log_error()) {
      SPDK_ERRLOG("%s object %.256s offset:%lu len:%lu failed errno:%d (%s)\n",
        ctx->is_read ? "read" : "write",
        ctx->object_name.c_str(),
        ctx->offset,
        ctx->len,
        objerrno,
        spdk_strerror(objerrno));
    }
  } else if (dur_us >= object_store::slow_io_warn_us()) {
    uint64_t suppressed = 0;
    if (ctx->mgr == nullptr || ctx->mgr->should_log_slow_io(&suppressed)) {
      SPDK_WARNLOG(
        "slow object_store %s object %.256s offset %lu len %lu dur %lluus core %u suppressed %" PRIu64 "\n",
        ctx->is_read ? "read" : "write",
        ctx->object_name.c_str(),
        ctx->offset,
        ctx->len,
        dur_us,
        core_sharded::get_core_sharded().this_shard_id(),
        suppressed);
      if (ctx->data_done_tick != 0) {
        SPDK_WARNLOG(
          "object_store stages object %s data_us %" PRIu64 " metadata_us %" PRIu64 "\n",
          ctx->object_name.c_str(),
          data_us,
          metadata_us);
      }
    }
  } else {
    SPDK_DEBUGLOG(object_store,
      "object_store done %s object %s offset %lu len %lu dur %lluus core %u\n",
      ctx->is_read ? "read" : "write",
      ctx->object_name.c_str(),
      ctx->offset,
      ctx->len,
      dur_us,
      core_sharded::get_core_sharded().this_shard_id());
  }

  if (ctx->pin_buf) {
    SPDK_DEBUGLOG(object_store, "free pin_buf: %p\n", ctx->pin_buf);
    spdk_free(ctx->pin_buf);
  }
  ctx->cb_fn(ctx->arg, objerrno);
  delete ctx;
}

static void created_blob_delete_done(void* arg, int delete_errno) {
  auto* ctx = static_cast<blob_rw_ctx*>(arg);
  if (delete_errno && (ctx->mgr == nullptr || ctx->mgr->should_log_error())) {
    SPDK_ERRLOG("rollback object %s blobid:%" PRIu64 " failed errno:%d (%s)\n",
      ctx->object_name.c_str(), ctx->blobid, delete_errno, spdk_strerror(delete_errno));
  }
  ctx->cb_fn(ctx->arg, ctx->original_error);
  delete ctx;
}

static void created_blob_close_done(void* arg, int close_errno) {
  auto* ctx = static_cast<blob_rw_ctx*>(arg);
  if (close_errno) {
    if (ctx->mgr == nullptr || ctx->mgr->should_log_error()) {
      SPDK_ERRLOG("rollback object %s blobid:%" PRIu64 " close failed errno:%d (%s)\n",
        ctx->object_name.c_str(), ctx->blobid, close_errno, spdk_strerror(close_errno));
    }
    ctx->cb_fn(ctx->arg, ctx->original_error);
    delete ctx;
    return;
  }
  spdk_bs_delete_blob(ctx->bs, ctx->blobid, created_blob_delete_done, ctx);
}

void object_store::cleanup_created_blob(blob_rw_ctx* ctx, int original_error) {
  ctx->original_error = original_error;
  if (ctx->pin_buf) {
    spdk_free(ctx->pin_buf);
    ctx->pin_buf = nullptr;
  }
  if (ctx->mgr != nullptr) {
    auto it = ctx->mgr->table.find(ctx->object_name);
    if (it != ctx->mgr->table.end() && it->second.origin.blob == ctx->blob) {
      ctx->mgr->table.erase(it);
    }
  }
  if (ctx->blob == nullptr || ctx->bs == nullptr) {
    ctx->cb_fn(ctx->arg, ctx->original_error);
    delete ctx;
    return;
  }
  spdk_blob_close(ctx->blob, created_blob_close_done, ctx);
}

void object_store::sync_object_size_done(void *arg, int objerrno) {
  auto* ctx = static_cast<blob_rw_ctx*>(arg);
  if (!objerrno && ctx->mgr != nullptr) {
    auto it = ctx->mgr->table.find(ctx->object_name);
    if (it != ctx->mgr->table.end() && it->second.origin.blob == ctx->blob) {
      it->second.logical_size = ctx->snapshot_size ? ctx->pending_size
        : std::max(it->second.logical_size, ctx->pending_size);
    }
  }
  complete_blob_rw(ctx, objerrno);
}

// 所有读写最终都会进入这个回调。
void object_store::rw_done(void *arg, int objerrno) {
  struct blob_rw_ctx* ctx = (struct blob_rw_ctx*)arg;

  if (objerrno) {
    if (ctx->created) {
      cleanup_created_blob(ctx, objerrno);
      return;
    }
    complete_blob_rw(ctx, objerrno);
    return;
  }

  // This callback is also used for reads.  Record the completion of the
  // actual blob I/O before a write potentially enters metadata sync below.
  ctx->data_done_tick = spdk_get_ticks();

  if (!ctx->is_read && ctx->mgr && ctx->blob) {
    auto it = ctx->mgr->table.find(ctx->object_name);
    if (it != ctx->mgr->table.end() && it->second.origin.blobid != 0 &&
        it->second.origin.blob != nullptr) {
      const auto bounded_size = std::min<uint64_t>(ctx->offset + ctx->len, object_store::blob_size);
      const auto previous_size = it->second.logical_size;
      const auto new_size = ctx->snapshot_size.value_or(std::max<uint32_t>(
        previous_size, static_cast<uint32_t>(bounded_size)));

      // The data write has already completed.  If this write stays within the
      // published logical size, the size xattr is unchanged and another
      // metadata flush only adds a full blobstore sync to the hot path.
      if (!ctx->snapshot_size && new_size == previous_size) {
        complete_blob_rw(ctx, 0);
        return;
      }

      if (ctx->size_persisted && new_size == ctx->persisted_size) {
        it->second.logical_size = new_size;
        complete_blob_rw(ctx, 0);
        return;
      }

      const auto size = new_size;
      if (spdk_blob_set_xattr(ctx->blob, "size", &size, sizeof(size)) != 0) {
        if (ctx->created) {
          cleanup_created_blob(ctx, -EIO);
        } else {
          complete_blob_rw(ctx, -EIO);
        }
        return;
      }
      ctx->pending_size = new_size;
      // Blob data writes are durable independently, but the logical length is
      // metadata.  Do not report a successful write until the length xattr is
      // durable as well, otherwise a restart can make a valid tail block look
      // empty to Stat/Get/List.
      spdk_blob_sync_md(ctx->blob, sync_object_size_done, ctx);
      return;
    }
  }

  complete_blob_rw(ctx, 0);
}

// 只有非对齐的读写，会经过这个回调。
// 预先读取对齐内容，再根据 is_read 决定，写回磁盘或者返回给用户。
void object_store::read_done(void *arg, int objerrno) {
  struct blob_rw_ctx* ctx = (struct blob_rw_ctx*)arg;
  char*  pin_buf;

  if (objerrno) {
    if (ctx->mgr == nullptr || ctx->mgr->should_log_error()) {
      SPDK_ERRLOG("prior read object %s offset:%lu len:%lu start_lba:%lu num_lba:%lu failed errno:%d (%s)\n",
          ctx->object_name.c_str(), ctx->offset, ctx->len, ctx->start_lba, ctx->num_lba,
          objerrno, spdk_strerror(objerrno));
    }
    if (ctx->created) {
      cleanup_created_blob(ctx, objerrno);
      return;
    }
    complete_blob_rw(ctx, objerrno);
		return;
	}

  pin_buf = (char *)((uintptr_t)ctx->pin_buf + (ctx->offset & (ctx->blocklen - 1)));
  if (ctx->is_read) {
    memcpy(ctx->buf, pin_buf, ctx->len);
    rw_done(ctx, 0);
  } else {
    memcpy(pin_buf, ctx->buf, ctx->len);
    const auto backend_submit_started_at = std::chrono::steady_clock::now();
    spdk_blob_io_write(ctx->blob, ctx->channel,
                   ctx->pin_buf, ctx->start_lba, ctx->num_lba,
                   rw_done, ctx);
    observability::observe_stage(
      "write", "backend_submit",
      std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - backend_submit_started_at).count(),
      0);
  }
}

void object_store::create_done(void *arg, spdk_blob_id blobid, int objerrno) {
  struct blob_create_ctx* ctx = (struct blob_create_ctx*)arg;
  ctx->create_done_tick = spdk_get_ticks();
  observability::observe_stage(
    "write", "blob_create", elapsed_us_since(ctx->create_submit_tick), objerrno);
  if (objerrno) {
    if (ctx->mgr == nullptr || ctx->mgr->should_log_error()) {
      SPDK_ERRLOG("name:%s blobid:%" PRIu64 " create failed errno:%d (%s)\n",
          ctx->object_name.c_str(), blobid, objerrno, spdk_strerror(objerrno));
    }
    ctx->cb_fn(ctx->arg, objerrno);
    delete ctx;
		return;
	}

  ctx->blobid = blobid;

  spdk_bs_open_blob(ctx->mgr->bs, blobid, open_done, ctx);
}

void object_store::open_done(void *arg, struct spdk_blob *blob, int objerrno) {
  struct blob_create_ctx* ctx = (struct blob_create_ctx*)arg;

  observability::observe_stage(
    "write", "blob_open", elapsed_us_since(ctx->create_done_tick), objerrno);

  if (objerrno) {
    SPDK_ERRLOG("name:%s blobid:%" PRIu64 " open failed:%s\n",
        ctx->object_name.c_str(), ctx->blobid, spdk_strerror(objerrno));
    struct failed_open {
      std::unique_ptr<blob_create_ctx> create;
      int error;
    };
    spdk_bs_delete_blob(ctx->mgr->bs, ctx->blobid, [](void* arg, int rc) {
      std::unique_ptr<failed_open> failed(static_cast<failed_open*>(arg));
      if (rc) SPDK_ERRLOG("failed to reclaim unopened blob: %d\n", rc);
      failed->create->cb_fn(failed->create->arg, failed->error);
    }, new failed_open{std::unique_ptr<blob_create_ctx>(ctx), objerrno});
  	return;
  }
  SPDK_DEBUGLOG(object_store, "name:%s blobid:%" PRIu64 " opened in core %u\n",
      ctx->object_name.c_str(), ctx->blobid, ctx->shard_id);

  // 成功打开
  struct object_store::object obj;
  obj.origin.blobid = spdk_blob_get_id(blob);
  obj.origin.blob = blob;
  const auto persisted_size = ctx->xattr.logical_size;
  // Keep the name alive for the I/O context. Moving it into the table first
  // leaves ctx->object_name empty and skips the logical-size update in
  // rw_done for the first write to a newly created object.
  ctx->mgr->table.emplace(ctx->object_name, std::move(obj));

  blob_readwrite(ctx->mgr, blob, ctx->mgr->channel, ctx->object_name, ctx->offset, ctx->buf, ctx->len,
                 ctx->cb_fn, ctx->arg, ctx->is_read, !ctx->is_read, persisted_size, !ctx->is_read,
                 ctx->padded_write, ctx->snapshot_size);
  delete ctx;
}

/**
 * stop()停止运行，close掉所有blob
 *
 * Snapshot handles are closed on creation; preserve their persistent blobs.
 */
void object_store::stop(object_rw_complete cb_fn, void* arg) {
  for (auto& blob : _pending_destroy) {
    if (!blob.blob) continue;
    object entry{};
    entry.origin = blob;
    table.emplace(std::to_string(blob.blobid), std::move(entry));
    blob.blob = nullptr;
  }
  struct blob_stop_ctx* ctx = new blob_stop_ctx();

  for (auto it = table.begin(); it != table.end();) {
    if (!it->second.origin.blob && !it->second.recover.blob) table.erase(it++);
    else ++it;
  }

  if (table.empty()) {
    cb_fn(arg, 0);
    delete ctx;
    return;
  }

  ctx->table = std::exchange(table, {});
  ctx->it = ctx->table.begin();
  ctx->bs = bs;
  ctx->cb_fn = cb_fn;
  ctx->arg = arg;

  // SPDK_NOTICELOG("object_name:%s origin close.\n", ctx->it->first.c_str());
  spdk_blob_close(ctx->it->second.origin.blob, close_done, ctx);
}

void object_store::close_done(void *arg, int objerrno) {
  struct blob_stop_ctx* ctx = (struct blob_stop_ctx*)arg;

  if (objerrno) {
    SPDK_ERRLOG("object_name:%s delete failed:%s\n",
        ctx->it->first.c_str(), spdk_strerror(objerrno));
    ctx->cb_fn(ctx->arg, objerrno);
    delete ctx;
		return;
	}

  auto& object = ctx->it->second;
  if (auto* recovery = std::exchange(object.recover.blob, nullptr)) {
    spdk_blob_close(recovery, close_done, ctx);
    return;
  }

  ++ctx->it;
  // if all object deleted
  if (ctx->it == ctx->table.end()) {
    ctx->cb_fn(ctx->arg, 0);
    delete ctx;
		return;
  }

  // delete next object
  // SPDK_NOTICELOG("object_name:%s origin close.\n", ctx->it->first.c_str());
  spdk_blob_close(ctx->it->second.origin.blob, close_done, ctx);
}

struct object_store::destroy_context {
  object_store* owner;
  object_rw_complete done;
  void* arg;

  void finish(int rc) {
    std::unique_ptr<destroy_context> self(this);
    done(arg, rc);
  }
};

void object_store::destroy_next(destroy_context* ctx) {
  auto& pending = ctx->owner->_pending_destroy;
  if (pending.empty()) return ctx->finish(0);
  auto& item = pending.front();
  if (item.blob) {
    spdk_blob_close(item.blob, [](void* arg, int rc) {
      auto* ctx = static_cast<destroy_context*>(arg);
      if (rc) return ctx->finish(rc);
      ctx->owner->_pending_destroy.front().blob = nullptr;
      destroy_next(ctx);
    }, ctx);
    return;
  }
  spdk_bs_delete_blob(ctx->owner->bs, item.blobid, [](void* arg, int rc) {
    auto* ctx = static_cast<destroy_context*>(arg);
    if (rc && rc != -ENOENT) return ctx->finish(rc);
    ctx->owner->_pending_destroy.pop_front();
    destroy_next(ctx);
  }, ctx);
}

void object_store::destroy(object_rw_complete cb_fn, void* arg) {
  for (const auto& [_, entry] : table) {
    if (entry.origin.blob) _pending_destroy.push_back(entry.origin);
    if (entry.recover.blob) _pending_destroy.push_back(entry.recover);
    for (const auto& snap : entry.snap_list) _pending_destroy.push_back(snap.snap_blob);
  }
  table.clear();
  destroy_next(new destroy_context{this, std::move(cb_fn), arg});
}

int object_store::get_xattr(const std::string& name, const char* key, std::string_view& out) const {
    const auto it = table.find(name);
    if (it == table.end()) return -ENOENT;
    if (!it->second.origin.blob) return -EIO;
    const void* value = nullptr;
    size_t length = 0;
    if (spdk_blob_get_xattr_value(it->second.origin.blob, key, &value, &length)) return -ENODATA;
    out = {static_cast<const char*>(value), length};
    return 0;
}

namespace {
void complete_object_metadata(void* arg, int rc) {
    std::unique_ptr<std::function<void(int)>> done(static_cast<std::function<void(int)>*>(arg));
    (*done)(rc);
}

void persist_object_metadata(spdk_blob* blob, std::function<void(int)> done) {
    const auto shard = core_sharded::get_core_sharded().this_shard_id();
    spdk_blob_sync_md(blob, complete_object_metadata,
        new std::function<void(int)>([shard, done = std::move(done)](int rc) mutable {
            if (rc) return done(rc);
            storage_flush(shard, std::move(done));
        }));
}
}

void object_store::persist_xattr(const std::string& name, const char* key, std::string_view value,
                             std::function<void(int)> done) {
    const auto it = table.find(name);
    if (it == table.end()) { done(-ENOENT); return; }
    auto* blob = it->second.origin.blob;
    const auto rc = spdk_blob_set_xattr(blob, key, value.data(), value.size());
    if (rc) { done(rc); return; }
    persist_object_metadata(blob, std::move(done));
}

void object_store::release_payload(const std::string& name, std::function<void(int)> done) {
    const auto it = table.find(name);
    if (it == table.end()) { done(-ENOENT); return; }
    auto* blob = it->second.origin.blob;
    if (!spdk_blob_get_num_clusters(blob)) {
        return persist_object_metadata(blob, std::move(done));
    }
    spdk_blob_resize(blob, 0, complete_object_metadata,
        new std::function<void(int)>([blob, done = std::move(done)](int rc) mutable {
            if (rc) { done(rc); return; }
            persist_object_metadata(blob, std::move(done));
        }));
}

std::optional<uint64_t> object_store::validate_slow_io_config(const std::string& value) {
    return chunkserver::config::validate_unsigned("osd", slow_io_config_key, value);
}
