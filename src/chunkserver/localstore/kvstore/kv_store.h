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

#include "runtime/memory/spdk_buffer.h"
#include "runtime/memory/buffer_pool.h"
#include "localstore/kvstore/kv_types.h"
#include "runtime/memory/buffer_encoding.h"
#include "localstore/logstore/log_store.h"
#include "kv_checkpoint.h"
#include "runtime/utils.h"

#include <spdk/env.h>
#include <spdk/util.h>
#include <absl/container/flat_hash_map.h>
#include <optional>
#include <string>
#include <vector>
#include <stdlib.h>

using kvstore_rw_complete = std::function<void (void *, int)>;

class kvstore;
class kvstore_loader;

struct op {
  std::string key;
  std::optional<std::string> value;
};


struct kvstore_write_ctx {
  std::vector<op> ops;
  uint64_t op_length;
  bool flush;
  kvstore* kvs;

  kvstore_rw_complete cb_fn;
  void* arg;
};

struct kvstore_read_ctx {
  kvstore* kvs;
  kvstore_loader* kvloader;

  kvstore_rw_complete cb_fn;
  void* arg;
  uint64_t start_pos;
  uint64_t len;
  spdk_buffer read_buf;
  localstore::log_store* rblob;
};

struct kvstore_ckpt_ctx {
  kvstore* kvs;
  kv_checkpoint* kv_ckpt;

  kvstore_rw_complete cb_fn;
  void* arg;

  buffer_list bl;
};

class kvstore {
public:
    kvstore(std::unique_ptr<localstore::log_store> rblob, uint32_t shard_id)
      : wal(std::move(rblob))
      , checkpoint(shard_id){
        uint32_t lcore = spdk_env_get_current_core();
        uint32_t sockid = spdk_env_get_socket_id(lcore);
        char* wbuf = (char*)spdk_malloc(32_MB,
                        0x1000, NULL, sockid,
                        SPDK_MALLOC_DMA);
        char* rbuf = (char*)spdk_malloc(32_MB,
                        0x1000, NULL, sockid,
                        SPDK_MALLOC_DMA);
        write_buf = spdk_buffer(wbuf, 32_MB);
        read_buf = spdk_buffer(rbuf, 32_MB);
    }

    ~kvstore() {
        spdk_free(write_buf.get_buf());
        spdk_free(read_buf.get_buf());
        if (_kv_store_persistence_poller) {
            spdk_poller_unregister(&_kv_store_persistence_poller);
        }
    }

    bool buffers_ready() { return write_buf.get_buf() && read_buf.get_buf(); }

    void start() {
        _kv_store_persistence_poller = spdk_poller_register_named(kv_store_persistence_poller, this, 100000, "kv_store_persistence_poller");
        SPDK_INFOLOG(kvlog, "start kvstore in shard %u, thread  %lu\n",
            core_sharded::get_core_sharded().this_shard_id(), utils::get_spdk_thread_id());
    }

    void clear() {
        table.clear();
    }

    //只有在load_kvstore时才会调用
    void set_checkpoint_blobid(spdk_blob_id checkpoint_blob_id, spdk_blob_id new_checkpoint_blob_id, spdk_blob_id retired){
        checkpoint.set_checkpoint_blobid(checkpoint_blob_id, new_checkpoint_blob_id, retired);
    }

    void stop(kvstore_rw_complete cb_fn, void* arg) {
        uint32_t shard_id = core_sharded::get_core_sharded().this_shard_id();
        SPDK_INFOLOG(kvlog, "stop kvstore in shard %u, thread %lu \n",
            shard_id, utils::get_spdk_thread_id());
        if (_kv_store_persistence_poller) {
            /* 注意：注册、注销poller要在一个thread里，一个cpu core有一个thread，因此注册、注销poller要在一个cpu core里
             */
            spdk_poller_unregister(&_kv_store_persistence_poller);
            _kv_store_persistence_poller = nullptr;
        }

        if (working) {
            pending_stop = std::move(cb_fn);
            pending_stop_arg = arg;
            return;
        }
        auto waiters = std::exchange(commit_waiters, {});
        for (const auto& waiter : waiters)
            waiter(-ECANCELED);
        wal->close(
          [cb_fn = std::move(cb_fn), this](void* arg, int rberrno){
            SPDK_NOTICELOG("kvstore stop\n");
            checkpoint.stop(
              [cb_fn = std::move(cb_fn), rberrno](void* arg, int checkpoint_rc){
                  cb_fn(arg, rberrno ? rberrno : checkpoint_rc);
              },
              arg);
          },
          arg);
    }

    void put(std::string key, std::optional<std::string> value) {
        op_length += LengthString(key)  + LengthOptString(value);
        op_log.emplace_back(std::move(key), std::move(value));
    }

    // remove只是放在op_log数组中，可以直接move进来
    void remove(std::string key) {
        op_length += LengthString(key)  + LengthOptString(std::nullopt);
        op_log.emplace_back(std::move(key), std::nullopt);
    }

    std::optional<std::string> get(std::string key) {
        if (auto it = table.find(key); it != table.end()) {
            return it->second;
        }
        return std::nullopt;
    }

    void apply_op(std::string key, std::optional<std::string> value) {
        auto it = table.find(key);
        if (it != table.end()) {
            if (value) {
                it->second = std::move(*value);                     // 更新
            } else {
                table.erase(it);                                    // 删除
            }
        } else {
            if (value) {
                table.emplace(std::move(key), std::move(*value));   // 插入
            } else {
                // 非法操作，删除一个不存在的值
                SPDK_DEBUGLOG(kvlog, "error deleting non existent key: %s", key.c_str());
            }
        }
    }

    // Wait for the next WAL batch containing the caller's pending writes.
    // Called on the owning shard immediately after enqueueing those writes.
    void on_pending_commit(std::function<void(int)> done) {
        if (!need_commit()) {
            done(-EINVAL);
            return;
        }
        commit_waiters.emplace_back(std::move(done));
    }

    bool need_commit() { return op_log.size() > 0; }

    /**
     * commit: 把当前的op_log追加到磁盘。
     *
     * 现在用户不应该主动调用了，因为poller中会执行。
     */
    void commit(kvstore_rw_complete cb_fn, void* arg) {
        if (working) {
            cb_fn(arg, -EBUSY);
            return;
        }

        if (!need_commit()) {
            cb_fn(arg, 0);
            return;
        }
        auto waiters = std::exchange(commit_waiters, {});
        const bool flush = !waiters.empty();
        if (flush) {
            cb_fn = [done = std::move(cb_fn), waiters = std::move(waiters)](void* arg, int rc) {
                for (const auto& waiter : waiters)
                    waiter(rc);
                done(arg, rc);
            };
        }
        constexpr auto header = 2 * sizeof(uint64_t);
        if (!write_buf.get_buf() || op_length > write_buf.size() - header) {
            cb_fn(arg, !write_buf.get_buf() ? -ENOMEM : -E2BIG);
            return;
        }
        working = true;

        struct kvstore_write_ctx* ctx = new kvstore_write_ctx();
        ctx->flush = flush;
        ctx->ops = std::exchange(op_log, {});
        ctx->op_length = std::exchange(op_length, 0);
        ctx->cb_fn = cb_fn;
        ctx->arg = arg;
        ctx->kvs = this;

        serialize_op(ctx->ops);

        buffer_list bl;
        auto buf = spdk_buffer(write_buf.get_buf(), SPDK_ALIGN_CEIL(write_buf.used(), 4096));
        SPDK_DEBUGLOG(kvlog, "op size:%lu op_length:%lu op used:%lu commit used:%lu aligned size:%lu\n",
                ctx->ops.size(), ctx->op_length, write_buf.used()-sizeof(uint64_t)*2, write_buf.used(), buf.size());
        bl.append_buffer(buf);
        wal->append(bl, commit_done, ctx);
    }

    static void commit_done(void *arg, rblob_rw_result result, int rberrno) {
        struct kvstore_write_ctx* ctx = (kvstore_write_ctx*)arg;

        if (rberrno) {
            SPDK_ERRLOG("kvstore commit failed:%s\n", spdk_strerror(rberrno));
            ctx->kvs->op_log.insert(ctx->kvs->op_log.begin(), ctx->ops.begin(), ctx->ops.end());
            ctx->kvs->op_length += ctx->op_length;
            ctx->kvs->finish_work(std::move(ctx->cb_fn), ctx->arg, rberrno);
            delete ctx;
            return;
        }

        for (auto& op : ctx->ops) {
            ctx->kvs->apply_op(op.key, op.value);
        }

        SPDK_DEBUGLOG(kvlog, "commit result start_pos:%lu len:%lu, used:%lu size:%lu remain:%lu\n",
                result.start_pos, result.len, ctx->kvs->wal->used(), ctx->kvs->wal->size(), ctx->kvs->wal->remain());
        SPDK_DEBUGLOG(kvlog, "commit_done, rblob back pos %lu  front pos %lu\n", ctx->kvs->wal->back_pos(), ctx->kvs->wal->front_pos());
        auto finish = [ctx](int rc) {
            std::unique_ptr<kvstore_write_ctx> write(ctx);
            ctx->kvs->finish_work(std::move(ctx->cb_fn), ctx->arg, rc);
        };
        if (ctx->flush)
            storage_flush(core_sharded::get_core_sharded().this_shard_id(), std::move(finish));
        else
            finish(0);
    }

    void serialize_op(std::vector<op>& ops) {
        write_buf.reset();

        // 1.保存本次写的 total_size (uint64_t)：
        //    total_size = sizeof(uint64_t) + sizeof(uint64_t) + op序列化后的size
        //   先占好位置，序列化结束后再写入
        write_buf.inc(sizeof(uint64_t));

        // 2.保存op个数
        PutFixed64(write_buf, ops.size());

        for (auto& op : ops) {
            SPDK_DEBUGLOG(kvlog, "++++++  key: %s value: %s\n", op.key.c_str(), op.value ? op.value->c_str() : "(delete)");
            PutString(write_buf, op.key);
            PutOptString(write_buf, op.value);
        }

        uint64_t data_size = write_buf.used();
        encode_fixed64(write_buf.get_buf(), data_size);
    }

    bool deserialize_op(uint64_t size, std::vector<op>& ops) {
        spdk_buffer input(read_buf.get_buf(), size);
        uint64_t stored_size = 0;
        uint64_t count = 0;
        if (!GetFixed64(input, stored_size) || stored_size != size ||
            !GetFixed64(input, count) || count > input.remain() / (2 * sizeof(uint64_t))) {
            return false;
        }
        ops.reserve(count);
        while (count--) {
            op entry;
            if (!GetString(input, entry.key) || !GetOptString(input, entry.value)) return false;
            ops.push_back(std::move(entry));
        }
        return input.remain() == 0;
    }

public:
    /**
     * work的逻辑：
     *                   <是否需要checkpoint?>
     *                   Yes /         \ No
     *        save_checkpoint() ---> <是否需要commit?>
     *                                Yes /         \ No
     *                              commit() ---> [no operation]
     * 整个流程不可重入，因此用 working 变量上锁。
     */
    static int kv_store_persistence_poller(void *arg) {
        kvstore* ctx = (kvstore*)arg;
        return ctx->maybe_work() ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;
    }

    bool maybe_work() {
        // SPDK_NOTICELOG("maybe_work working:%d need_checkpoint:%d need_commit():%d\n",
        //                 working, need_checkpoint(), need_commit());
        if (working) { return false; }

        if (need_checkpoint()) {
            SPDK_DEBUGLOG(kvlog, "need_checkpoint. op_length:%lu wal->remain:%lu\n",
                        op_length, wal->remain());
            // save checkpoint之后commit
            save_checkpoint(
              [](void* arg, int ckerrno){
                  kvstore* kvs = (kvstore*)arg;
                  kvs->commit([](void *, int){ }, nullptr);
              },
              this);
            return true;
        } else if (need_commit()) {
            SPDK_DEBUGLOG(kvlog, "need_commit. op_length:%lu op_size:%lu wal->remain:%lu\n",
                        op_length, op_log.size(), wal->remain());
            // 如果不需要save checkpoint，就判断是否需要commit
            commit([](void *, int){ }, nullptr);
            return true;
        }
        return false;
    }

    /// TODO: 这里可以改成，判断rblob剩余空间，是否足够op_log下一次写入
    bool need_checkpoint() { return op_length > wal->remain(); }

public:
    /**
     * checkpoint: 把整个table全部内容序列化到一个blob中，然后把rblob全部trim。
     */
    void save_checkpoint(kvstore_rw_complete cb_fn, void* arg) {
        if (working) {
            cb_fn(arg, -EBUSY);
            return;
        }
        working = true;

        auto* ctx = new kvstore_ckpt_ctx{.kvs = this, .kv_ckpt = &checkpoint,
            .cb_fn = std::move(cb_fn), .arg = arg};
        uint64_t bytes = sizeof(uint64_t);
        for (const auto& [key, value] : table) {
            bytes += LengthString(key) + LengthString(value);
        }

        buffer_list bl;
        const auto pages = SPDK_CEIL_DIV(bytes, 4096);
        for (uint64_t page = 0; page < pages; ++page) {
            auto buffer = buffer_pool_get();
            if (!buffer.get_buf()) {
                free_buffer_list(bl);
                checkpoint_trim_complete(ctx, -ENOMEM);
                return;
            }
            bl.append_buffer(buffer);
        }
        buffer_list_encoder encoder(bl);
        encoder.put(table.size());
        for (const auto& [key, value] : table) {
            encoder.put(key);
            encoder.put(value);
        }
        ctx->bl = std::move(bl);

        SPDK_DEBUGLOG(kvlog, "table serialized. map size:%lu buffer_list size:%lu in core %u\n",
            table.size(), ctx->bl.bytes(), core_sharded::get_core_sharded().this_shard_id());
        checkpoint.start_checkpoint(ctx->bl.bytes(), checkpoint_start_complete, ctx);
    }

    // 开始之后直接写
    static void checkpoint_start_complete(void *arg, int ckerror) {
        struct kvstore_ckpt_ctx* ctx = (kvstore_ckpt_ctx*)arg;
        if (ckerror) {
            checkpoint_failed(ctx, ckerror);
            return;
        }

        // SPDK_WARNLOG("checkpoint_start_complete\n");
        ctx->kv_ckpt->write_checkpoint(ctx->bl, checkpoint_write_complete, ctx);
    }

    // 写完就finish
    static void checkpoint_write_complete(void *arg, int ckerror) {
        struct kvstore_ckpt_ctx* ctx = (kvstore_ckpt_ctx*)arg;
        if (ckerror) {
            checkpoint_failed(ctx, ckerror);
            return;
        }
        auto shard_id = core_sharded::get_core_sharded().this_shard_id();

        SPDK_DEBUGLOG(kvlog, "checkpoint_write_complete in shard %u\n", shard_id);


//        auto stop_done = [shard_id](void *arg, int kverrno){
//            kvstore::checkpoint_finish_complete(arg, kverrno);
//        };

        ctx->kv_ckpt->finish_checkpoint(shard_id, kvstore::checkpoint_finish_complete, ctx);
    }

    // finish之后trim
    static void checkpoint_finish_complete(void *arg, int ckerror) {
        struct kvstore_ckpt_ctx* ctx = (kvstore_ckpt_ctx*)arg;
        if (ckerror) {
            checkpoint_failed(ctx, ckerror);
            return;
        }

        // SPDK_WARNLOG("checkpoint_finish_complete\n");
        const auto shard = core_sharded::get_core_sharded().this_shard_id();
        storage_flush(shard, [ctx, shard](int rc) {
            if (rc) { checkpoint_trim_complete(ctx, rc); return; }
            ctx->kvs->wal->trim_back(ctx->kvs->wal->used(),
                [ctx, shard](void*, int rc) {
                    if (rc) { checkpoint_trim_complete(ctx, rc); return; }
                    storage_flush(shard, [ctx](int rc) { checkpoint_trim_complete(ctx, rc); });
                }, nullptr);
        });
    }

    static void checkpoint_failed(kvstore_ckpt_ctx* ctx, int rc) {
        ctx->kv_ckpt->delete_new_blob([ctx, rc](void*, int cleanup_rc) {
            if (cleanup_rc) SPDK_ERRLOG("checkpoint cleanup failed: %d\n", cleanup_rc);
            checkpoint_trim_complete(ctx, rc);
        }, nullptr);
    }

    // trim后调用cb_fn
    static void checkpoint_trim_complete(void *arg, int ckerror) {
        struct kvstore_ckpt_ctx* ctx = (kvstore_ckpt_ctx*)arg;

        SPDK_DEBUGLOG(kvlog, "checkpoint_trim_complete in core %u\n", core_sharded::get_core_sharded().this_shard_id());
        free_buffer_list(ctx->bl);
        ctx->kvs->finish_work(std::move(ctx->cb_fn), ctx->arg, ckerror);
        delete ctx;
    }

public:
    /**
     * 从磁盘中加载checkpoint到table中。一般是从磁盘恢复时使用。
     */
    void load_checkpoint(kvstore_rw_complete cb_fn, void* arg) {
        struct kvstore_ckpt_ctx* ctx = new kvstore_ckpt_ctx();

        ctx->kvs = this;
        ctx->cb_fn = std::move(cb_fn);
        ctx->arg = arg;
        ctx->kv_ckpt = &checkpoint;

        checkpoint.open_checkpoint(checkpoint_open_complete, ctx);
    }

    static void checkpoint_open_complete(void *arg, int ckerror) {
        struct kvstore_ckpt_ctx* ctx = (kvstore_ckpt_ctx*)arg;

        if(-ENODEV == ckerror){
            SPDK_INFOLOG(kvlog, "checkpoint open failed:%s\n", spdk_strerror(ckerror));
            ctx->cb_fn(ctx->arg, 0);
            delete ctx;
            return;
        }
        if (ckerror) {
            SPDK_ERRLOG("checkpoint open failed:%s\n", spdk_strerror(ckerror));
            ctx->cb_fn(ctx->arg, ckerror);
            delete ctx;
            return;
        }

        auto size = ctx->kv_ckpt->checkpoint_size();
        if (size % 4096 != 0) {
            SPDK_ERRLOG("checkpoint invalid size:%lu\n", size);
            ctx->cb_fn(ctx->arg, -EINVAL);
            delete ctx;
            return;
        }
        ctx->bl = make_buffer_list(size / 4096);
        if (size > 0 && ctx->bl.bytes() < size) {
            SPDK_ERRLOG("checkpoint buffer pool exhausted. size:%lu got:%lu\n", size, ctx->bl.bytes());
            free_buffer_list(ctx->bl);
            ctx->cb_fn(ctx->arg, -ENOMEM);
            delete ctx;
            return;
        }
        // SPDK_WARNLOG("checkpoint_open_complete, size:%lu.\n", size);
        ctx->kv_ckpt->read_checkpoint(ctx->bl, checkpoint_read_complete, ctx);
    }

    /**
     * TODO: 修改整个库的序列化的逻辑。增加异常处理机制。
     */
    static void checkpoint_read_complete(void *arg, int ckerror) {
        struct kvstore_ckpt_ctx* ctx = (kvstore_ckpt_ctx*)arg;
        buffer_list_encoder bl_encoder(ctx->bl);
        uint64_t table_size = 0;
        bool rc = true;

        if (ckerror) {
            SPDK_ERRLOG("checkpoint read failed:%s\n", spdk_strerror(ckerror));
            goto complete;
        }

        rc = bl_encoder.get(table_size);
        if (!rc) { goto complete; }

        // SPDK_DEBUGLOG(kvlog, "table_size:%lu.\n", table_size);
        for (uint64_t i = 0; i < table_size; i++) {
            std::string key, value;
            rc = bl_encoder.get(key);
            if (!rc) { goto complete; }

            rc = bl_encoder.get(value);
            if (!rc) { goto complete; }

            // SPDK_WARNLOG("-- key %s value %s\n", key.c_str(), value.c_str());
            ctx->kvs->table.emplace(std::move(key), std::move(value));
        }
        // SPDK_WARNLOG("after read checkpoint, table size:%lu.\n", ctx->kvs->table.size());

      complete:
        if (!rc) {
            SPDK_ERRLOG("bl_encoder get failed.\n");
            ckerror = -EBADMSG;
        }
        free_buffer_list(ctx->bl);
        ctx->cb_fn(ctx->arg, ckerror);
        delete ctx;
    }

    size_t size() { return table.size(); }

    template <typename Visit>
    bool visit_prefix(std::string_view prefix, Visit&& visit) const {
        for (const auto& [key, value] : table) {
            if (key.starts_with(prefix) && !visit(std::string_view(key).substr(prefix.size()), value)) return false;
        }
        return true;
    }

    void replay(kvstore_rw_complete cb_fn, void* arg);

private:
    absl::flat_hash_map<std::string, std::string> table;
    std::vector<op> op_log;
    uint64_t op_length = 0;

    spdk_buffer write_buf;
    spdk_buffer read_buf;
    std::unique_ptr<localstore::log_store> wal;
    kv_checkpoint checkpoint;
    // checkpoint和commit都由poller触发执行
    struct spdk_poller *_kv_store_persistence_poller = nullptr;
    bool working = false;
    std::vector<std::function<void(int)>> commit_waiters;
    kvstore_rw_complete pending_stop;
    void* pending_stop_arg = nullptr;

    void finish_work(kvstore_rw_complete done, void* arg, int rc) {
        working = false;
        auto stop_done = std::move(pending_stop);
        auto* stop_arg = pending_stop_arg;
        done(arg, rc);
        if (stop_done) stop(std::move(stop_done), stop_arg);
    }

    friend class kvstore_loader;
};

class kvstore_loader {
public:
    kvstore_loader(kvstore* k)
    : kvs(k)
    , rblob(kvs->wal.get())
    , read_buf(kvs->read_buf)
    , pos(rblob->back_pos())
    , end(rblob->front_pos()) { };

    // commit一批op，叫做一个batch
    // 每次读只读一个batch
    void replay_one_batch(kvstore_rw_complete cb_fn, void* arg) {
        struct kvstore_read_ctx* ctx;

        ctx = new kvstore_read_ctx();
        ctx->kvs = this->kvs;
        ctx->kvloader = this;
        ctx->cb_fn = cb_fn;
        ctx->arg = arg;
        ctx->start_pos = pos;
        ctx->len = 4096;
        ctx->read_buf = read_buf;
        ctx->rblob = rblob;

        read_buf.reset();
        auto buf = spdk_buffer(read_buf.get_buf(), 4096);
        // SPDK_WARNLOG("kv replay_one_batch read start:%lu len:%lu\n", ctx->start_pos, ctx->len);
        rblob->read(ctx->start_pos, 4096, buf, replay_one_batch_done, ctx, true);
    }

    static void replay_one_batch_done(void* arg, rblob_rw_result result, int rberrno) {
        struct kvstore_read_ctx* ctx = (struct kvstore_read_ctx*)arg;
        uint64_t data_size{0};

        if (rberrno) {
            SPDK_ERRLOG("kv replay_one_batch fail. start:%lu len:%lu error:%s\n", ctx->start_pos, ctx->len, spdk_strerror(rberrno));
            ctx->cb_fn(ctx->arg, rberrno);
            delete ctx->kvloader;
            delete ctx;
            return;
        }

        // rolling_blob 用 len == 0 表示已经读到日志尾部。此时 read_buf
        // 可能仍保留上一次读取的内容，不能继续反序列化旧数据，否则会在
        // EOF 处同步递归 replay，最终耗尽栈并导致 OSD 崩溃。
        if (result.len == 0) {
            ctx->rblob->finish_legacy_replay(ctx->start_pos);
            ctx->cb_fn(ctx->arg, 0);
            delete ctx->kvloader;
            delete ctx;
            return;
        }

        ctx->read_buf.reset();
        GetFixed64(ctx->read_buf, data_size);
        const auto remaining = ctx->rblob->size() - (ctx->start_pos - ctx->rblob->back_pos());
        if (data_size && (data_size < 2 * sizeof(uint64_t) ||
            data_size > ctx->read_buf.size() || SPDK_ALIGN_CEIL(data_size, 4096) > remaining)) {
            const auto rc = ctx->start_pos < ctx->rblob->front_pos() ? -EBADMSG : 0;
            if (!rc) ctx->rblob->finish_legacy_replay(ctx->start_pos);
            ctx->cb_fn(ctx->arg, rc);
            delete ctx->kvloader;
            delete ctx;
            return;
        }
        // 每次都先读4096个字节，超出大小才会继续读
        if (data_size > ctx->len) {
            ctx->len = SPDK_ALIGN_CEIL(data_size, 4096);
            auto buf = spdk_buffer(ctx->read_buf.get_buf() + 4096, ctx->len - 4096);
            // SPDK_WARNLOG("kv replay_one_batch continue. start:%lu len:%lu\n",
            // ctx->start_pos + 4096, ctx->len - 4096);
            ctx->rblob->read(ctx->start_pos + 4096, ctx->len - 4096, buf, replay_one_batch_done, ctx, true);
            return;
        }

        std::vector<op> ops;
        if (data_size && !ctx->kvs->deserialize_op(data_size, ops)) {
            const auto rc = ctx->start_pos < ctx->rblob->front_pos() ? -EBADMSG : 0;
            if (!rc) ctx->rblob->finish_legacy_replay(ctx->start_pos);
            ctx->cb_fn(ctx->arg, rc);
            delete ctx->kvloader;
            delete ctx;
            return;
        }
        for (auto& op : ops) {
            SPDK_INFOLOG(kvlog, "------  key: %s value: %s\n", op.key.c_str(), op.value.value_or("nullopt").c_str());
            ctx->kvs->apply_op(op.key, op.value);
        }

        //加载kvstore的rblob时，front_pos()位置之后可能还有有效的数据，必须能到遇到无效数据时才停止读取
        bool finished = ops.size() == 0;
        // 如果还没有 replay 到终点，就继续 replay
        auto replayed_pos = ctx->start_pos + ctx->len;
        // bool finished = replayed_pos >= ctx->kvloader->end;
        // SPDK_DEBUGLOG(kvlog, "kv table size:%lu. replayed_pos:%lu end:%lu finish?%d.\n",
        //         ctx->kvs->table.size(), replayed_pos, ctx->kvloader->end, finished);
        if (!finished) {
            ctx->start_pos = replayed_pos;
            ctx->len = 4096;

            ctx->read_buf.reset();
            auto buf = spdk_buffer(ctx->read_buf.get_buf(), 4096);
            // SPDK_NOTICELOG("kv replay next batch. start:%lu len:%lu\n", ctx->start_pos, ctx->len);
            ctx->rblob->read(ctx->start_pos, 4096, buf, replay_one_batch_done, ctx, true);
            return;
        }
        ctx->rblob->finish_legacy_replay(ctx->start_pos);
        SPDK_DEBUGLOG(kvlog, "rblob back pos %lu  front pos %lu\n", ctx->rblob->back_pos(), ctx->rblob->front_pos());

        // 到这里说明replay完成了，到达终点
        ctx->cb_fn(ctx->arg, rberrno);
        delete ctx->kvloader;
        delete ctx;
        return;
    }

    kvstore* kvs;
    localstore::log_store* rblob;
    spdk_buffer read_buf;
    uint64_t pos;
    uint64_t end;
};

/**
 * 只有在load_kvstore时会调用此函数
 * 先load_checkpoint，然后replay所有的op。
 */
inline void kvstore::replay(kvstore_rw_complete cb_fn, void* arg) {
    /*
     * 删除kv_checkpoint的_new_blob。
     * 当save_checkpoint没有结束时遇到osd掉线，会导致kv_checkpoint的_new_blob是不完整的，因此需要删除，
     * 之后会重新触发save_checkpoint
     */
    checkpoint.delete_new_blob(
      [this, cb_fn = std::move(cb_fn)](void *arg, int kverrno){
        if(kverrno){
          cb_fn(arg, kverrno);
          return;
        }

        auto kvloader = new kvstore_loader(this);
        SPDK_DEBUGLOG(kvlog, "rblob back pos %lu  front pos %lu\n", kvloader->rblob->back_pos(), kvloader->rblob->front_pos());
        load_checkpoint(
          [cb_fn = std::move(cb_fn), arg] (void *arg1, int kverrno) {
              kvstore_loader* kvloader = (struct kvstore_loader*)arg1;
              if(kverrno){
                  cb_fn(arg, kverrno);
                  delete kvloader;
                  return;
              }
              kvloader->replay_one_batch(std::move(cb_fn), arg);
          },
          kvloader);

      },
      arg);

}

using make_kvs_complete = std::function<void (void *arg, struct kvstore* kvs, int kverrno)>;

void make_kvstore(struct spdk_blob_store *bs,
                  struct spdk_io_channel *channel,
                  make_kvs_complete cb_fn, void* arg);

void load_kvstore(spdk_blob_id blob_id, spdk_blob_id checkpoint_blob_id,
                  spdk_blob_id new_checkpoint_blob_id, struct spdk_blob_store *bs,
                  struct spdk_io_channel *channel,
                  make_kvs_complete cb_fn, void* arg, spdk_blob_id retired = 0);
