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

#include "localstore/core/blob_manager.h"
#include "localstore/kvstore/kv_store.h"

#include <spdk/string.h>
#include <assert.h>

class storage_manager;
class object_store;

storage_manager& global_storage(uint32_t shard_id);


using storage_op_complete = std::function<void (void *, int)>;

void storage_init(std::string& bdev_name, const std::string& uuid, bool force,
                  storage_op_complete cb_fn, void* arg);

void storage_fini(storage_op_complete cb_fn, void* arg);

void storage_load(std::string& bdev_name, storage_op_complete cb_fn, void* arg,
                  std::string* osd_uuid = nullptr, blob_scan_handlers handlers = {});

/**
 * storage_manager管理一个核上的共享kvstore。
 * 对象由PG管理，Raft日志属于pg/mutable/raftgroup。
 */
class storage_manager {
public:
  // Bind an ObjectStore to the owner shard and close it before storage_fini.
  static object_store open_object_store(uint32_t shard_id);

  // Owner-shard completion receives the open handle once, possibly inline.
  // The caller owns the handle and any required durability barrier.
  static void create_open_blob(uint32_t shard_id, const spdk_blob_opts&,
                               std::function<void(spdk_blob*, int)> complete);

  storage_manager() { }

  void start(uint32_t shard_id, storage_op_complete cb_fn, void* arg) {
      make_kvstore(global_blobstore(shard_id), global_io_channel(shard_id),
        [this, cb_fn = std::move(cb_fn)](void *arg, kvstore* kvs, int error){
            if (error) {
                SPDK_ERRLOG("storage start failed. error:%s\n", spdk_strerror(error));
                cb_fn(arg, error);
                return;
            }

            this->_kvstore = kvs;
            this->_started = true;
            SPDK_INFOLOG(storage_log, "The storage manager has been started\n");
            cb_fn(arg, 0);
            return;
        }, arg
      );
  }

  void stop(storage_op_complete cb_fn, void* arg) {
    if(!_kvstore){
        cb_fn(arg, 0);
        return;
    }
    _kvstore->stop(
        [this, cb_fn = std::move(cb_fn)](void *arg, int error){
            if (error) {
                SPDK_ERRLOG("storage stop failed. error:%s\n", spdk_strerror(error));
            }
            
            SPDK_INFOLOG(storage_log, "The storage manager has been stopped\n");
            /* 注意：kvstore的析构函数里会注销poller,需要在这个kv所属的core里注销
             *（注册、注销poller要在一个thread里，一个cpu core有一个thread，因此注册、注销poller要在一个cpu core里）、
             */
            delete std::exchange(_kvstore, nullptr);
            _started = false;
            cb_fn(arg, error);
            return;
        }, arg
    );
  }

  void load(uint32_t shard_id, spdk_blob_id blob_id, spdk_blob_id checkpoint_blob_id, spdk_blob_id new_checkpoint_blob_id, 
          storage_op_complete cb_fn, void* arg, spdk_blob_id retired){
      load_kvstore(
        blob_id, 
        checkpoint_blob_id, 
        new_checkpoint_blob_id, 
        global_blobstore(shard_id), 
        global_io_channel(shard_id),
        [this, cb_fn = std::move(cb_fn)](void *arg, kvstore* kvs, int error){
            if (error) {
                SPDK_ERRLOG("load storage failed. error:%s\n", spdk_strerror(error));
                cb_fn(arg, error);
                return;
            }

            this->_kvstore = kvs;
            this->_started = true;
            cb_fn(arg, 0);
            return;
        }, 
        arg, retired);
  }

  kvstore* kvs() {
      assert(_started);
      return _kvstore;
  }

private:
  kvstore* _kvstore = nullptr;
  bool _started = false;
};
