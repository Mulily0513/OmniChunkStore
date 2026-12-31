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
#include <deque>

#include "localstore/objectstore/object_types.h"
#include "runtime/time_check.h"

#include <absl/container/flat_hash_map.h>
#include <spdk/blob.h>
#include <spdk/blob_bdev.h>
#include <spdk/env.h>
#include <spdk/event.h>
#include <spdk/string.h>

#include <atomic>
#include <functional>
#include <string>
#include <map>
#include <vector>
#include <errno.h>
// typedef void (*object_rw_complete)(void *arg, int errno);
using object_rw_complete = std::function<void (void *arg, int objerrno)>;

class object_store {
public:
  static constexpr uint32_t blob_cluster = 4;
  static constexpr uint32_t cluster_size = 1024 * 1024;
  static constexpr uint32_t blob_size = blob_cluster * cluster_size;
  static constexpr uint32_t unit_size = 512;
  static constexpr const char* slow_io_config_key = "slow_io_warn_us";
  static std::optional<uint64_t> validate_slow_io_config(const std::string& value);
  static void set_slow_io_warn_us(uint64_t value) noexcept {
    _slow_io_warn_us.store(value, std::memory_order_relaxed);
  }
  static uint64_t slow_io_warn_us() noexcept {
    return _slow_io_warn_us.load(std::memory_order_relaxed);
  }

private:
  inline static std::atomic<uint64_t> _slow_io_warn_us{100000};

public:
  // 此处有坑，channel 必须从外部传进 object_store 才可以。
  // 不可以在 object_store 内部调用 spdk_bs_alloc_io_channel，否则bs无法正常unload
  object_store(struct spdk_blob_store *bs, struct spdk_io_channel *channel)
  : bs(bs)
  , channel(channel) { }

  ~object_store(){
  //   // for (auto& pr : table) {
  //   //   delete pr.second;
  //   // }
  }

  /**
   * 由于要直接读写blob，这里的buf务必用spdk_malloc申请。len的单位是字节，而不是io unit。
   */
  void read(std::string object_name,
            uint64_t offset, char* buf, uint64_t len,
            object_rw_complete cb_fn, void* arg);

  void write(std::string object_name,
             uint64_t offset, char* buf, uint64_t len,
             object_rw_complete cb_fn, void* arg);

  void install_snapshot(std::string object_name, char* buf, uint32_t logical_size,
                        object_rw_complete cb_fn, void* arg);

  // Stage payload bytes without syncing the object's xattrs. The caller owns
  // per-object exclusion and the subsequent data and metadata flushes.
  void write_staged(std::string object_name, char* buf, uint64_t len,
                    object_rw_complete cb_fn, void* arg, std::string_view staging_id = {});

  void delete_object(std::string object_name,
                     object_rw_complete cb_fn, void* arg);

  void stop(object_rw_complete cb_fn, void* arg);

  void snap_create(std::map<std::string, xattr_val_type>& xattr, std::string object_name, std::string snap_name,
                   object_rw_complete cb_fn, void* arg);

  void snap_delete(std::string object_name, std::string snap_name,
                   object_rw_complete cb_fn, void* arg);
    
  void recovery_create(std::map<std::string, xattr_val_type>& xattr, std::string object_name, 
                 object_rw_complete cb_fn, void* arg);

  void recovery_read(std::string object_name, char* buf,
                 object_rw_complete cb_fn, void* arg);

  void recovery_delete(std::string object_name,
                 object_rw_complete cb_fn, void* arg);

  bool is_exist(std::string object_name){
      auto it = table.find(object_name);
      return it != table.end() && it->second.origin.blobid != 0 && it->second.origin.blob != nullptr;
  }

  bool stat_size(const std::string& object_name, uint32_t* size) const;
  void update_size(const std::string& object_name, uint64_t end_offset);

  struct object_info {
    std::string object_name;
    uint32_t size{0};
  };

  // Return active object blobs in lexical order.  Object blobs are immutable
  // at the localstore level with respect to their names; writes only change
  // their data and persisted logical size.  The marker is exclusive.
  std::vector<object_info> list_objects(const std::string& prefix,
                                        const std::string& marker,
                                        uint32_t limit,
                                        bool* has_more) const;

  void destroy(object_rw_complete cb_fn, void* arg);

  // Storage errors are still returned to every caller, but repeated failures
  // (for example ENOSPC while a client retries) must not turn into a log/CPU
  // storm on the SPDK reactor.
  bool should_log_error() noexcept {
    if (_error_log_count++ == 0) {
      return true;
    }
    return _error_log_time_check.check_and_update();
  }

  // Slow-I/O diagnostics must not become a second bottleneck when the
  // backend is already overloaded. Allow one detailed sample per second and
  // report how many samples were suppressed with the next warning.
  bool should_log_slow_io(uint64_t* suppressed) noexcept {
    if (_slow_io_log_count++ == 0 || _slow_io_log_time_check.check_and_update()) {
      if (suppressed != nullptr) {
        *suppressed = _slow_io_log_suppressed;
      }
      _slow_io_log_suppressed = 0;
      return true;
    }
    ++_slow_io_log_suppressed;
    return false;
  }
private:
  void readwrite(std::string object_name,
                     uint64_t offset, char* buf, uint64_t len,
                     object_rw_complete cb_fn, void* arg, bool is_read);
  void create_blob(std::string object_name,
                     uint64_t offset, char* buf, uint64_t len,
                     object_rw_complete cb_fn, void* arg, bool is_read, bool padded_write = false,
                     std::string_view staging_id = {}, std::optional<uint32_t> snapshot_size = std::nullopt);

  static void blob_readwrite(object_store* mgr,
                       struct spdk_blob *blob, struct spdk_io_channel * channel,
                       std::string object_name, uint64_t offset, char* buf, uint64_t len,
                       object_rw_complete cb_fn, void* arg, bool is_read,
                       bool size_persisted = false, uint32_t persisted_size = 0,
                       bool created = false, bool padded_write = false,
                       std::optional<uint32_t> snapshot_size = std::nullopt);
  // 下面都是一些回调函数
  static void rw_done(void *arg, int objerrno);
  static void read_done(void *arg, int objerrno);
  static void create_done(void *arg, spdk_blob_id blobid, int objerrno);
  static void open_done(void *arg, struct spdk_blob *blob, int objerrno);
  static void close_done(void *arg, int objerrno);
  static void sync_md_done(void *arg, int bserrno);

  static void snap_delete_complete(void *arg, int objerrno);  // 用户主动删除snapshot
  static void snap_create_complete(void *arg, spdk_blob_id snap_id, int objerrno);

  static void recovery_create_complete(void *arg, spdk_blob_id blob_id, int objerrno);
  static void recovery_open_complete(void *arg, struct spdk_blob *blob, int objerrno);
  static void recovery_close_complete(void *arg, int objerrno);
  static void recovery_delete_complete(void *arg, int objerrno);
  static void recovery_read_complete(void *arg, int objerrno);
  static void delete_complete(void *arg, int objerrno);
  static void delete_close_complete(void *arg, int objerrno);

  static bool is_lba_aligned(uint64_t offset, uint64_t length) {
    uint32_t lba_size = object_store::unit_size;
    if ((offset % lba_size == 0) && (length % lba_size == 0)) {
      return true;
    }
    return false;
  }

  static void get_page_parameters(uint64_t offset, uint64_t length,
		        uint64_t *start_lba, uint32_t *lba_size, uint64_t *num_lba) {
    uint64_t end_lba;

    *lba_size = object_store::unit_size;
    *start_lba = offset / *lba_size;
    end_lba = (offset + length - 1) / *lba_size;
    *num_lba = (end_lba - *start_lba + 1);
  }

public:
  struct snap {
    omnistore_blob     snap_blob;
    std::string snap_name;
  };
  struct object {
    omnistore_blob         origin;
    omnistore_blob         recover;
    std::list<snap> snap_list;
    uint32_t               logical_size{0};
  };
  //快照版本链表的结点。
  using container = absl::flat_hash_map<std::string, object>;

  // 加载的时候把pg也加载进去
  void set_pg(std::string pg) {
    this->pg = std::move(pg);
  }

  void load(container objects){
      table = std::move(objects);
  }
  
  using iterator = container::iterator;
  using const_iterator = container::const_iterator;
  const_iterator objects_begin() const { return table.begin(); }
  const_iterator objects_end() const { return table.end(); }
  std::string pg;
  // Metadata views are borrowed until the next mutation on this shard.
  int get_xattr(const std::string&, const char*, std::string_view&) const;
  void persist_xattr(const std::string&, const char*, std::string_view, std::function<void(int)>);
  void release_payload(const std::string&, std::function<void(int)>);
  int visit_names(const std::function<int(const std::string&)>& visit) const {
      for (const auto& entry : table) {
          if (int rc = visit(entry.first)) return rc;
      }
      return 0;
  }
private:
  // A failed bulk deletion retains only the unfinished IDs and open handles.
  std::deque<omnistore_blob> _pending_destroy;
  struct destroy_context;
  static void destroy_next(destroy_context*);
  container table;
  static void cleanup_created_blob(struct blob_rw_ctx*, int);
  static void sync_object_size_done(void*, int);
  // Borrowed from LocalStore for the lifetime of this owner-shard store.
  struct spdk_blob_store *bs;
  struct spdk_io_channel *channel;
  utils::time_check _error_log_time_check{std::chrono::seconds{1}};
  uint64_t _error_log_count{0};
  utils::time_check _slow_io_log_time_check{std::chrono::seconds{1}};
  uint64_t _slow_io_log_count{0};
  uint64_t _slow_io_log_suppressed{0};
  //std::map<std::string,std::list<snap_Node*>> snap_hashlist;//这个hash表时存储快照的链式hash。
};
