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

#include "object_store.h"
#include "runtime/memory/spdk_buffer.h"

#include <spdk/log.h>
#include <vector>

using recovery_op_complete = std::function<void (void *arg, int rerrno)>;

class object_recovery;

struct recovery_op_ctx {
    object_recovery *recv;
    object_store *obs;

    recovery_op_complete cb_fn;
    void* arg;

    std::map<std::string, xattr_val_type> xattr;
};


class object_recovery {
public:
  object_recovery(object_store *obs) : _obs(obs) { }

  /**
   * 创建所有对象的recovery snapshot。
   */
  void recovery_create(std::map<std::string, xattr_val_type>&& xattr, recovery_op_complete cb_fn, void* arg) {
      const auto rc = _obs->visit_names([this](const std::string& name) {
          uint32_t logical_size = 0;
          if (!_obs->stat_size(name, &logical_size) || logical_size > object_store::blob_size)
              return -EILSEQ;
          _objects.push_back({name, logical_size});
          return 0;
      });
      if (rc) _objects.clear();
      if (_objects.empty()) { cb_fn(arg, rc); return; }
      recovery_op_ctx* ctx = new recovery_op_ctx{.recv = this, .obs = _obs, 
                                    .cb_fn = std::move(cb_fn), .arg = arg, .xattr = std::move(xattr)};
      iter_start();
      auto next_name = iter_next_name();
      // SPDK_DEBUGLOG(object_store, "object name:%s create recovery.\n", next_name.c_str());
      _obs->recovery_create(ctx->xattr, next_name, recovery_create_continue, ctx);
  }

  static void recovery_create_continue(void *arg, int rerrno) {
      struct recovery_op_ctx* ctx = (struct recovery_op_ctx*)arg;

      if (rerrno) {
          ctx->cb_fn(ctx->arg, rerrno);
          delete ctx;
          return;
      }

      if (!ctx->recv->iter_is_end()) {
          auto next_name = ctx->recv->iter_next_name();
          // SPDK_DEBUGLOG(object_store, "object name:%s create recovery.\n", next_name.c_str());
          ctx->obs->recovery_create(ctx->xattr, next_name, recovery_create_continue, ctx);
          return;
      }

      ctx->cb_fn(ctx->arg, 0);
      delete ctx;
  }

  std::vector<std::string> recovery_get_obj_names(size_t start, size_t num){
      std::vector<std::string> object_names;
      size_t index = start;
      size_t end = start + num;

      while(!iter_is_end(index) && index < end){
          object_names.emplace_back(get_iter_name(index));
          index++;
      }
      return std::move(object_names);
  }

  /**
   * 每次读取一个对象的全部 4_MB 数据。迭代结束时，errno返回-ENOENT。
   */
  void recovery_read_iter_first(recovery_op_complete cb_fn, char* buf, void* arg) {
      iter_start();
      if (iter_is_end()) {
          cb_fn(arg, -ENOENT);
          return ;
      }
      auto next_name = iter_next_name();
      SPDK_DEBUGLOG(object_store, "object name:%s read.\n", next_name.c_str());
      _obs->recovery_read(next_name, buf, std::move(cb_fn), arg);
  }

  void recovery_read_iter_next(recovery_op_complete cb_fn, char* buf, void* arg) {
      if (iter_is_end()) {
          cb_fn(arg, -ENOENT);
          return;
      }
      auto next_name = iter_next_name();
      SPDK_DEBUGLOG(object_store, "object name:%s read.\n", next_name.c_str());
      _obs->recovery_read(next_name, buf, std::move(cb_fn), arg);
  }

  /**
   * 删除所有对象的recovery snapshot。
   */
  void recovery_delete(recovery_op_complete cb_fn, void* arg) {
      if (_objects.empty()) {
          cb_fn(arg, 0);
          return;
      }
      recovery_op_ctx* ctx = new recovery_op_ctx{.recv = this, .obs = _obs,
                                    .cb_fn = std::move(cb_fn), .arg = arg};
      iter_start();
      auto next_name = iter_next_name();
      // SPDK_DEBUGLOG(object_store, "object name:%s delete.\n", next_name.c_str());
      _obs->recovery_delete(next_name, recovery_delete_continue, ctx);
  }

  static void recovery_delete_continue(void *arg, int rerrno) {
      struct recovery_op_ctx* ctx = (struct recovery_op_ctx*)arg;

      if (rerrno) {
          ctx->cb_fn(ctx->arg, rerrno);
          delete ctx;
          return;
      }

      if (!ctx->recv->iter_is_end()) {
          auto next_name = ctx->recv->iter_next_name();
          // SPDK_DEBUGLOG(object_store, "object name:%s delete.\n", next_name.c_str());
          ctx->obs->recovery_delete(next_name, recovery_delete_continue, ctx);
          return;
      }

      ctx->cb_fn(ctx->arg, 0);
      delete ctx;
  }

  void iter_start() { idx = 0; }

  const std::string& iter_next_name() { return _objects[idx++].name; }

  bool iter_is_end() const { return idx == _objects.size(); }

  bool iter_is_end(size_t index) const { return index == _objects.size(); }
  const std::string& get_iter_name(size_t index) const { return _objects[index].name; }
  uint32_t get_iter_size(size_t index) const { return _objects[index].size; }
  size_t get_iter_idx() { return idx; }

private:
  struct snapshot_object {
      std::string name;
      uint32_t size;
  };
  object_store *_obs;
  std::vector<snapshot_object> _objects;
  size_t idx = 0;
};
