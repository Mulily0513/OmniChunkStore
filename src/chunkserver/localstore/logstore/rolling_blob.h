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

#include "localstore/logstore/log_store.h"
#include "runtime/memory/buffer_pool.h"
#include "runtime/memory/spdk_buffer.h"
#include "localstore/core/blob_types.h"
#include "runtime/units.h"
#include "runtime/memory/buffer_encoding.h"

#include "runtime/core_sharded.h"

#include <spdk/blob.h>
#include <spdk/blob_bdev.h>
#include <spdk/env.h>
#include <spdk/event.h>
#include <spdk/string.h>

#include <functional>
#include <map>
#include <memory>
#include <errno.h>
#include <sstream>

struct rblob_rw_ctx {
  bool is_read;
  struct spdk_blob *blob;
  struct spdk_io_channel *channel;

  iovecs iov; // 持有iovec数组本身的内存
  uint64_t start_pos;
  uint64_t lba;
  uint64_t len;
  uint64_t prefix = 0;

  rblob_rw_complete cb_fn;
  void* arg;

  struct rblob_rw_ctx* next;
  rolling_blob* rb;
};

struct rblob_md_ctx {
  bool is_load;
  rolling_blob* rblob;

  rblob_op_complete cb_fn;
  void* arg;
};

struct rblob_close_ctx {
  rblob_op_complete cb_fn;
  void* arg;
};


struct load_rblob_ctx {
  rolling_blob *rblob;
  buffer_list bl;

  rblob_op_complete cb_fn;
  void* arg;

  check_and_handle_data_func check;

  uint64_t pos;
  uint64_t length;
};

constexpr size_t default_load_read_size = 4_MB;

/**
 *  Case 1(not rolled):
 *   从左往右写，随着数据的增加，front往右推进，但此时还没写到blob最右侧。
 *   最前面4k是super block，保存一些基本元数据。
 *    __________________________________________________
 *    |begin       back|                  front|    end|
 *                     |<-------- used ------->|
 *
 *
 *  Case 2(rolled):
 *   数据向右写到了 blob 结尾处，要从 blob 的起始位置重新开始写。
 *   但front数字不会变小，它只会单调增加。对blob size取余，即可知道它在blob中的具体位置。
 *   后边的虚线为了方便理解，假设把blob拼接在右边。
 *    __________________________________________________ _ _ _ _ _ _ _ _ _ _ _ _
 *    |begin                         back|          end|        front|
 *                                       |<-- used1 -->|<-- used2 -->|
*/
class rolling_blob {
public:
    static constexpr uint64_t huge_blob_size = 1_GB;    // log 默认使用1G的blob，滚动写
    static constexpr uint64_t small_blob_size = 32_MB;    // kv 默认使用32M的blob，滚动写
    static constexpr uint64_t super_size = 4_KB;  // 最前面4K的super block保存这个blob的元数据
    static constexpr uint64_t unit_size = 512;

    rolling_blob(struct spdk_blob* b, struct spdk_io_channel *ch, uint64_t blob_size)
    : blob(b)
    , channel(ch)
    , blob_size(blob_size)
    , front(0, super_size)
    , back(0, super_size)
    , super(buffer_pool_get())
    {
        if(blob)
            blob_id = spdk_blob_get_id(blob);
    }

    spdk_blob* handle() const noexcept { return blob; }

    void stop() {
      SPDK_NOTICELOG("put rblob super buffer\n");
      buffer_pool_put(super);
    }

    void make_test() {
        front.lba = blob_size - 316_KB;
        back.lba = front.lba - 512_MB;
    }

    void append(spdk_buffer sb, rblob_rw_complete cb_fn, void* arg) {
        buffer_list bl;
        bl.append_buffer(sb);
        append(bl, cb_fn, arg);
    }

    void append(buffer_list bl, rblob_rw_complete cb_fn, void* arg) {
        struct rblob_rw_ctx* ctx;
        uint64_t length = bl.bytes();

        if (_failed || _appending || _truncating) {
            cb_fn(arg, {front.pos, length}, _failed ? -EIO : -EBUSY);
            return;
        }
        if (!length || length % unit_size || length > UINT64_MAX - front.pos) {
            cb_fn(arg, {front.pos, length}, -EINVAL);
            return;
        }
        if (length > available()) {
            SPDK_ERRLOG("append no space. length:%lu available:%lu\n", length, available());
            cb_fn(arg, {front.pos, length}, -ENOSPC);
            return;
        }

        if (bl.bytes() < length) {
            SPDK_ERRLOG("blob append buffer too short. bytes:%lu < length:%lu\n", bl.bytes(), length);
            cb_fn(arg, {front.pos, length}, -ENOMEM);
            return;
        }

        ctx = new rblob_rw_ctx();
        ctx->is_read = false;
        ctx->blob = blob;
        ctx->channel = channel;
        ctx->next = nullptr;
        ctx->rb = this;

        // 如果右侧空间足够，就直接写，不需要分割
        if (is_rolled() || length <= front_to_end()) {
            uint64_t start_pos = front.pos;

            ctx->iov = std::move(bl.to_iovec());
            if (ctx->iov.empty()) {
                delete ctx;
                cb_fn(arg, {start_pos, length}, -EINVAL);
                return;
            }
            ctx->start_pos = start_pos;
            ctx->lba = pos_to_lba(start_pos);
            ctx->len = length;
            ctx->cb_fn = std::move(cb_fn);
            ctx->arg = arg;

            SPDK_DEBUGLOG(blob_log, "blob append pos from:%lu (lba:%lu) len:%lu\n", ctx->start_pos, ctx->lba, ctx->len);
            _appending = true;
            spdk_blob_io_writev(blob, channel, ctx->iov.data(), ctx->iov.size(),
                                ctx->lba / unit_size, ctx->len / unit_size, rw_done, ctx);
            return;
        }

        // 如果右侧空间不够，就分成两次写。第一次写到end，第二次从4k开始继续往后写。
        struct rblob_rw_ctx* next = new rblob_rw_ctx();
        ctx->next = next;
        next->is_read = false;
        next->blob = blob;
        next->channel = channel;
        next->cb_fn = std::move(cb_fn);
        next->arg = arg;
        next->next = nullptr;
        next->rb = this;

        uint64_t first_len = front_to_end();
        uint64_t second_len = length - first_len;

        ctx->iov = std::move(bl.to_iovec(0, first_len));
        ctx->start_pos = front.pos; // 从front开始写
        ctx->lba = pos_to_lba(ctx->start_pos);
        ctx->len = first_len;

        next->iov = std::move(bl.to_iovec(first_len, second_len));
        if (ctx->iov.empty() || next->iov.empty()) {
            delete next;
            delete ctx;
            cb_fn(arg, {front.pos, length}, -EINVAL);
            return;
        }
        next->start_pos = front.pos + first_len;    // 从第一次写结束位置开始写
        next->lba = pos_to_lba(next->start_pos);
        next->len = second_len;
        next->prefix = first_len;

        SPDK_DEBUGLOG(blob_log, "blob append pos from:%lu (lba:%lu) len:%lu and from:%lu (lba:%lu) len:%lu\n",
                       ctx->start_pos, ctx->lba, first_len, next->start_pos, next->lba, second_len);
        _appending = true;
        spdk_blob_io_writev(blob, channel, ctx->iov.data(), ctx->iov.size(),
                                ctx->lba / unit_size, ctx->len / unit_size, rw_done, ctx);
    }

    void read(uint64_t start, uint64_t length, spdk_buffer sb, rblob_rw_complete cb_fn, void* arg, bool is_load = false) {
        buffer_list bl;
        bl.append_buffer(sb);
        read(start, length, bl, cb_fn, arg, is_load);
    }

    void read(uint64_t start, uint64_t length, buffer_list bl,
            rblob_rw_complete cb_fn, void* arg, bool is_load = false) {
        struct rblob_rw_ctx* ctx;

        if (start < back.pos) {
            SPDK_ERRLOG("read invalid pos. pos:%lu < back_pos:%lu\n", start, back.pos);
            cb_fn(arg, {start, length}, -EINVAL);
            return;
        }

        if (_failed) { cb_fn(arg, {start, length}, -EIO); return; }

        if (!is_load && (start > front.pos || length > front.pos - start)) {
            SPDK_ERRLOG("read over length. length:%lu > used:%lu\n", length, used());
            cb_fn(arg, {start, length}, -ENOSPC);
            return;
        }

        if(is_load){
            uint64_t max_pos = back.pos + size();
            /*
             *  读取的数据超过了back（数据起始地址）
            */
            if(start >= max_pos){
                cb_fn(arg, {start, 0}, 0);
                return;
            }
            if(start + length > max_pos){
                length = max_pos - start;
            }
        }

        if (bl.bytes() < length) {
            SPDK_ERRLOG("blob read buffer too short. bytes:%lu < length:%lu\n", bl.bytes(), length);
            cb_fn(arg, {start, length}, -ENOMEM);
            return;
        }
        if (length == 0) {
            cb_fn(arg, {start, 0}, 0);
            return;
        }

        ctx = new rblob_rw_ctx();
        ctx->is_read = true;
        ctx->blob = blob;
        ctx->channel = channel;
        ctx->next = nullptr;
        ctx->rb = this;

        // 如果这次读需要 roll，那就分成两次读
        if (need_roll(start, length)) {
            struct rblob_rw_ctx* next = new rblob_rw_ctx();
            ctx->next = next;
            next->is_read = true;
            next->blob = blob;
            next->channel = channel;
            next->cb_fn = std::move(cb_fn);
            next->arg = arg;
            next->next = nullptr;
            next->rb = this;

            uint64_t first_len = pos_to_end(start);
            uint64_t second_len = length - first_len;
            ctx->iov = std::move(bl.to_iovec(0, first_len));
            ctx->start_pos = start;
            ctx->lba = pos_to_lba(ctx->start_pos);
            ctx->len = first_len;

            next->iov = std::move(bl.to_iovec(first_len, second_len));
            if (ctx->iov.empty() || next->iov.empty()) {
                delete next;
                delete ctx;
                cb_fn(arg, {start, length}, -EINVAL);
                return;
            }
            next->start_pos = start + first_len;    // 从第一次写结束位置开始写
            next->lba = pos_to_lba(next->start_pos);
            next->len = second_len;
            next->prefix = first_len;

            SPDK_DEBUGLOG(blob_log, "blob read pos from:%lu (lba:%lu) len:%lu and from:%lu (lba:%lu) len:%lu\n",
                    ctx->start_pos, ctx->lba, first_len, next->start_pos, next->lba, second_len);
            spdk_blob_io_readv(blob, channel, ctx->iov.data(), ctx->iov.size(),
                            ctx->lba / unit_size, ctx->len / unit_size, rw_done, ctx);
            return;
        }

        // 除了需要分两次读写的情况，到这里就是可以一次性读取
        //虽然iovec数组本身在ctx结束后就析构了，但是外部传进来的bl，其每片地址指向的内存是一直存在的
        ctx->iov = bl.to_iovec(0, length);
        if (ctx->iov.empty()) {
            delete ctx;
            cb_fn(arg, {start, length}, -EINVAL);
            return;
        }
        ctx->start_pos = start;
        ctx->lba = pos_to_lba(start);
        ctx->len = length;
        ctx->cb_fn = std::move(cb_fn);
        ctx->arg = arg;

        SPDK_DEBUGLOG(blob_log, "blob read pos from:%lu (lba:%lu) len:%lu\n", ctx->start_pos, ctx->lba, length);
        spdk_blob_io_readv(blob, channel, ctx->iov.data(), ctx->iov.size(),
                            ctx->lba / unit_size, ctx->len / unit_size, rw_done, ctx);
        return;
    }

    void trim_back(uint64_t length, rblob_op_complete done, void* arg) {
        trim_range(length, false, std::move(done), arg);
    }

    void trim_front(uint64_t length, rblob_op_complete done, void* arg) {
        trim_range(length, true, std::move(done), arg);
    }

private:
    struct trim_operation {
        rolling_blob* owner;
        uint64_t start;
        uint64_t remaining;
        uint64_t boundary;
        bool tail;
        rblob_op_complete done;
        void* arg;
    };

    void trim_range(uint64_t length, bool tail, rblob_op_complete done, void* arg) {
        if (_failed || _trimming || (tail && _appending)) {
            done(arg, _failed ? -EIO : -EBUSY);
            return;
        }
        if (length > used() || length % unit_size) {
            done(arg, -EINVAL);
            return;
        }
        if (!length) { done(arg, 0); return; }

        _trimming = true;
        _truncating = tail;
        const auto start = tail ? front.pos - length : back.pos;
        auto* op = new trim_operation{this, start, length, start, tail, std::move(done), arg};
        unmap_next(op);
    }

    static void unmap_next(trim_operation* op) {
        auto& ring = *op->owner;
        const auto lba = ring.pos_to_lba(op->start);
        const auto length = std::min(op->remaining, ring.pos_to_end(op->start));
        op->start += length;
        op->remaining -= length;
        spdk_blob_io_unmap(ring.blob, ring.channel, lba / unit_size, length / unit_size,
            [](void* arg, int rc) {
                auto* op = static_cast<trim_operation*>(arg);
                auto& ring = *op->owner;
                if (rc) { trim_complete(op, rc); return; }
                if (op->remaining) { unmap_next(op); return; }
                // The first byte of the retained tail was recorded separately
                // from the advancing unmap cursor.
                const auto previous = op->tail ? ring.front.pos : ring.back.pos;
                if (op->tail) ring.set_front(op->boundary);
                else ring.set_back(op->start);
                ring.sync_md([op, previous](void*, int rc) {
                    if (rc) {
                        if (op->tail) op->owner->set_front(previous);
                        else op->owner->set_back(previous);
                    }
                    trim_complete(op, rc);
                }, nullptr);
            }, op);
    }

    static void trim_complete(trim_operation* raw, int rc) {
        std::unique_ptr<trim_operation> op(raw);
        auto& ring = *op->owner;
        ring._trimming = false;
        ring._truncating = false;
        // An earlier portion of a wrapped unmap may already be gone.
        if (rc) ring._failed = true;
        op->done(op->arg, rc);
    }

public:
    static void rw_done(void *arg, int rberrno) {
        struct rblob_rw_ctx* ctx = (struct rblob_rw_ctx*)arg;

        if(ctx->is_read)
            SPDK_DEBUGLOG(blob_log, "blob read pos done from:%lu (lba:%lu) len:%lu\n", ctx->start_pos, ctx->lba, ctx->len);
        else
            SPDK_DEBUGLOG(blob_log, "blob append done pos from:%lu (lba:%lu) len:%lu\n", ctx->start_pos, ctx->lba, ctx->len);

        if (rberrno) {
            SPDK_ERRLOG("rolling_blob lba:%lu len:%lu rw failed:%s\n", ctx->lba, ctx->len, spdk_strerror(rberrno));
            auto* completion = ctx->next ? ctx->next : ctx;
            if (!ctx->is_read) ctx->rb->_appending = false;
            const auto result = rblob_rw_result{completion->start_pos - completion->prefix,
                                                completion->len + completion->prefix};
            completion->cb_fn(completion->arg, result, rberrno);
            delete ctx->next;
            delete ctx;
            return;
        }

        // 如果有next指针，说明后面还有要执行的读写请求
        if (ctx->next) {
          struct rblob_rw_ctx* next = (struct rblob_rw_ctx*)ctx->next;
          // SPDK_NOTICELOG("rw_done to next:%lu len:%lu\n", next->lba, next->len);
          if (next->is_read) {
            spdk_blob_io_readv(next->blob, next->channel, next->iov.data(), next->iov.size(),
                              next->lba / unit_size, next->len / unit_size, rw_done, next);
          } else {
            spdk_blob_io_writev(next->blob, next->channel, next->iov.data(), next->iov.size(),
                              next->lba / unit_size, next->len / unit_size, rw_done, next);
          }
          delete(ctx);
          return;
        }

        // SPDK_NOTICELOG("rw_done finish:%lu len:%lu\n", ctx->lba, ctx->len);
        if (!ctx->is_read) {
            // 如果是写，可能要移动一下front
            ctx->rb->set_front(ctx->start_pos + ctx->len);
            ctx->rb->_appending = false;
        }

        ctx->cb_fn(ctx->arg, {ctx->start_pos - ctx->prefix, ctx->len + ctx->prefix}, rberrno);
        delete(ctx);
    }

public:
    // 同步元数据，其实就是写一次super block
    void sync_md(rblob_op_complete cb_fn, void* arg) {
        struct rblob_md_ctx* ctx = new rblob_md_ctx();
        ctx->is_load = false;
        ctx->rblob = this;
        ctx->cb_fn = std::move(cb_fn);
        ctx->arg = arg;

        serialize_super();
        SPDK_DEBUGLOG(blob_log, "sync_md, back pos %lu, front pos %lu\n", back.pos, front.pos);
        spdk_blob_io_write(blob, channel, super.get_buf(),
                            0, super.size() / unit_size, md_done, ctx);
    }

    void load_md(rblob_op_complete cb_fn, void* arg) {
        struct rblob_md_ctx* ctx = new rblob_md_ctx();
        ctx->is_load = true;
        ctx->rblob = this;
        ctx->cb_fn = std::move(cb_fn);
        ctx->arg = arg;

        spdk_blob_io_read(blob, channel, super.get_buf(),
                          0, super.size() / unit_size, md_done, ctx);
    }

    static void md_done(void *arg, int rberrno) {
        struct rblob_md_ctx* ctx = (struct rblob_md_ctx*)arg;

        if (rberrno) {
            SPDK_ERRLOG("rolling_blob sync md failed:%s\n", spdk_strerror(rberrno));
            ctx->cb_fn(ctx->arg, rberrno);
            delete ctx;
            return;
        }

        if (ctx->is_load) {
            ctx->rblob->deserialize_super();
        }

        /*
         * 因为super（里面包含front和back）并不是实时刷过到盘的，盘里的super数据front可能不是最新的，
         * 需要从盘里读取log解析最新的front
         * TODO
        */

        ctx->cb_fn(ctx->arg, 0);
        delete ctx;
    }

    void serialize_super() {
        super.reset();
        PutFixed64(super, back.lba);
        PutFixed64(super, back.pos);
        PutFixed64(super, front.lba);
        PutFixed64(super, front.pos);
    }

    void deserialize_super() {
        super.reset();
        GetFixed64(super, back.lba);
        GetFixed64(super, back.pos);
        GetFixed64(super, front.lba);
        GetFixed64(super, front.pos);
    }


    static void load_read_done(void *arg, rblob_rw_result res, int rberrno){
        load_rblob_ctx* ctx = (load_rblob_ctx* )arg;

        if (rberrno) {
            SPDK_ERRLOG("load (rblob pos:%lu len:%lu) read failed:%s\n",
                        ctx->pos, ctx->length, spdk_strerror(rberrno));
            free_buffer_list(ctx->bl);
            ctx->cb_fn(ctx->arg, rberrno);
            delete ctx;
            return;
        }

        while (ctx->bl.bytes() > res.len) {
            auto buffer = ctx->bl.pop_back_buffer();
            buffer_pool_put(buffer);
        }
        auto [more, consumed, request] = res.len ? ctx->check(ctx->bl, ctx->pos)
            : std::tuple<bool, uint64_t, uint64_t>{false, 0, 0};
        ctx->pos += consumed;
        free_buffer_list(ctx->bl);

        auto* blob = ctx->rblob;
        const auto remaining = blob->size() - (ctx->pos - blob->back_pos());
        if (more && remaining && (consumed || (request > res.len && request <= remaining))) {
            ctx->length = std::min(remaining, std::max(ctx->length, request));
            if (ctx->length == 0 || ctx->length % 4096 != 0) {
                SPDK_ERRLOG("load (rblob pos:%lu len:%lu) invalid length\n", ctx->pos, ctx->length);
                ctx->cb_fn(ctx->arg, -EINVAL);
                delete ctx;
                return;
            }
            ctx->bl = make_buffer_list(ctx->length / 4096);
            if (ctx->bl.bytes() < ctx->length) {
                SPDK_ERRLOG("load (rblob pos:%lu len:%lu) buffer pool exhausted\n", ctx->pos, ctx->length);
                free_buffer_list(ctx->bl);
                ctx->cb_fn(ctx->arg, -ENOMEM);
                delete ctx;
                return;
            }
            blob->read(ctx->pos, ctx->length, ctx->bl, load_read_done, ctx, true);
            return;
        }
        blob->set_front(ctx->pos);
        ctx->cb_fn(ctx->arg, 0);
        delete ctx;
    }

    /*
     * 这里得check用于检测读取的数据是否有效，类型是std::function<std::tuple<bool, uint64_t, uint64_t> (buffer_list &, uint64_t)>，
     *  check函数的第一个参数是读取的数据，第二个参数是读取数据的起始位置。 返回值是一个tuple，第一个成员表示数据是否完全有效，第二个成员
     * 是数据中有效的长度，第三个表示下次要读的长度（如果为0，则还按之前的长度来读取）
     */
    void load(rblob_op_complete cb_fn, void* arg, check_and_handle_data_func check, uint64_t read_unit = default_load_read_size){
        auto load_md_done = [this, read_unit, cb_fn = std::move(cb_fn), check = std::move(check)](void *arg, int lerrno){
            if(lerrno != 0){
                cb_fn(arg, lerrno);
                return;
            }

            SPDK_INFOLOG(blob_log, "load rblob: after load md back_pos %lu front_pos %lu\n", back_pos(), front_pos());
            uint64_t start = back_pos();
            if (read_unit == 0 || read_unit % 4096 != 0) {
                cb_fn(arg, -EINVAL);
                return;
            }
            auto bl = make_buffer_list(read_unit / 4096);
            if (bl.bytes() < read_unit) {
                SPDK_ERRLOG("load rblob (pos:%lu len:%lu) buffer pool exhausted\n", start, read_unit);
                free_buffer_list(bl);
                cb_fn(arg, -ENOMEM);
                return;
            }
            load_rblob_ctx* ctx = new load_rblob_ctx{.rblob = this, .cb_fn = std::move(cb_fn), .arg = arg,
                                        .check = std::move(check), .pos = start, .length = read_unit};
            ctx->bl = std::move(bl);
            read(start, read_unit, ctx->bl, load_read_done, ctx, true);
        };

        load_md(std::move(load_md_done), arg);
    }
public:
    void close(rblob_op_complete cb_fn, void* arg) {
      if (!blob) return cb_fn(arg, 0);
      auto* ctx = new rblob_close_ctx(
        [this, cb_fn = std::move(cb_fn)](void* arg, int rc) {
            if (!rc) blob = nullptr;
            cb_fn(arg, rc);
        }, arg);

      SPDK_DEBUGLOG(blob_log, "close rolling blob in core %u\n", core_sharded::get_core_sharded().this_shard_id());
      spdk_blob_close(blob, close_done, ctx);
    }

private:
    struct delete_blob_ctx {
        spdk_blob_id blobid;
        rblob_op_complete cb_fn;
        void* arg;
    };

    static void delete_blob_complete(void *arg, int rberrno) {
        struct delete_blob_ctx *ctx = (struct delete_blob_ctx *)arg;

        if(rberrno){
            SPDK_ERRLOG("delete blob 0x%lx failed:%s\n", ctx->blobid, spdk_strerror(rberrno));
        }
        ctx->cb_fn(ctx->arg, rberrno);
        delete ctx;
    }

public:
    void remove_blob(struct spdk_blob_store *bs, rblob_op_complete cb_fn, void* arg) {
        struct delete_blob_ctx *ctx = new delete_blob_ctx();
        ctx->blobid = blob_id;
        ctx->cb_fn = std::move(cb_fn);
        ctx->arg = arg;
        spdk_bs_delete_blob(bs, blob_id, delete_blob_complete, ctx);
    }

    static void close_done(void *arg, int rberrno) {
      struct rblob_close_ctx* ctx = (struct rblob_close_ctx*)arg;

      if (rberrno) {
          SPDK_ERRLOG("rolling_blob close failed:%s\n", spdk_strerror(rberrno));
          ctx->cb_fn(ctx->arg, rberrno);
          delete ctx;
          return;
      }

      ctx->cb_fn(ctx->arg, 0);
      delete ctx;
    }

public:
    uint64_t back_pos() { return back.pos; }

    uint64_t front_pos() { return front.pos; }

    uint64_t used() { return front.pos - back.pos; }

    /*
     * 判断是否需要trim
     * 空间使用率超过percent时需要trim
     */
    bool  should_trim(float percent) {
        return used() > 0 && used() >= size() * percent;
    }

    /*
     *  获取trim到的位置
     *  一次trim掉总空间比例为percent
     */
    uint64_t get_trim_pos(float percent){
        return back.pos + (size() * percent);
    }

    // 前面4k是super block，用户是不能用的
    uint64_t size() { return blob_size - super_size; }

    uint64_t remain() { return size() - used(); }

    std::string dump_state() {
      std::stringstream sstream;
      sstream << "\nback.pos:" << back.pos
              << " back.lba:" << back.lba
              << " front.pos:" << front.pos
              << " front.lba:" << front.lba
              << " used:" << used()
              << " size:" << size()
              << std::endl;
      return sstream.str();
    }

    /*
     *  只有在load时才会调用
     *
     */
    void set_back(uint64_t pos) { back = {pos, pos_to_lba(pos)}; }

    void set_front(uint64_t pos){
        front.pos = pos;
        front.lba = pos_to_lba(front.pos);
    }
private:
    bool is_rolled() {
        return front.pos / size()  != back.pos / size();
    }

    bool need_roll(uint64_t start, uint64_t length) {
        return length > pos_to_end(start);
    }

    uint64_t available() {
        return size() - used();
    }

    uint64_t front_to_end() {
        return end() - front.pos % size();
    }

    uint64_t pos_to_end(uint64_t pos) {
        return end() - pos % size();
    }

    // 可用区域的 begin 和 end
    uint64_t begin() { return 0; }
    uint64_t end() { return blob_size - super_size; }

    uint64_t pos_to_lba(uint64_t pos) { return pos % size() + super_size; }



private:
    struct location {
        uint64_t pos; // 在虚拟文件地址中的位置
        uint64_t lba; // 在 blob 中的地址
    };

    struct spdk_blob* blob;
    spdk_blob_id blob_id;
    struct spdk_io_channel *channel;
    uint64_t blob_size;

    location front;
    location back;
    spdk_buffer super;

    bool _appending = false;
    bool _trimming = false;
    bool _truncating = false;
    bool _failed = false;

    // 创建完，需要向blob中写入xattr，所以需要访问blob
};



using make_rblob_complete = std::function<void (void *arg, struct rolling_blob* rblob, int rberrno)>;

struct make_rblob_ctx {
    struct spdk_blob_store *bs;
    struct spdk_io_channel *channel;
    uint32_t shard_id;

    // Keep creation-time xattrs alive until SPDK has opened the new blob.
    // Without this, a crash between create_blob and the later metadata sync
    // leaves an allocated blob that cannot be recovered as a PG log.
    bool has_xattrs{false};
    struct spdk_blob_xattr_opts xattrs{};

    make_rblob_complete cb_fn;
    void* arg;
};

static void
make_open_done(void *arg, struct spdk_blob *blob, int rberrno) {
  struct make_rblob_ctx *ctx = (struct make_rblob_ctx *)arg;

  /// TODO(sunyifang): open 失败还是应该 close 掉，以后需要修改
  if (rberrno) {
      SPDK_ERRLOG("make_rolling_blob failed during open in shard %u. error:%s\n", ctx->shard_id , spdk_strerror(rberrno));
      ctx->cb_fn(ctx->arg, nullptr, rberrno);
      delete ctx;
      return;
  }

  uint64_t blob_size = spdk_blob_get_num_clusters(blob) * spdk_bs_get_cluster_size(ctx->bs);
  SPDK_INFOLOG(blob_log, "open rblob success in shard %u\n", ctx->shard_id);
  struct rolling_blob* rblob = new rolling_blob(blob, ctx->channel, blob_size);
  ctx->cb_fn(ctx->arg, rblob, 0);
  delete ctx;
}

static void
make_create_done(void *arg, spdk_blob_id blobid, int rberrno) {
  struct make_rblob_ctx *ctx = (struct make_rblob_ctx *)arg;

  if (rberrno) {
      SPDK_ERRLOG("make_rolling_blob failed during create in shard %u, error:%s\n", ctx->shard_id, spdk_strerror(rberrno));
      ctx->cb_fn(ctx->arg, nullptr, rberrno);
      delete ctx;
      return;
  }

  SPDK_INFOLOG(blob_log, "create success in shard %u\n", ctx->shard_id);
  spdk_bs_open_blob(ctx->bs, blobid, make_open_done, ctx);
}

inline void make_rolling_blob(struct spdk_blob_store *bs, struct spdk_io_channel *channel,
                       uint64_t size, make_rblob_complete cb_fn, void* arg,
                       const struct spdk_blob_xattr_opts *xattrs = nullptr)
{
  struct make_rblob_ctx* ctx;
  struct spdk_blob_opts opts;
  auto shard_id = core_sharded::get_core_sharded().this_shard_id();

  SPDK_DEBUGLOG(blob_log, "create rolling blob in shard %u\n", shard_id);
  ctx = new make_rblob_ctx{.bs = bs, .channel = channel, .shard_id = shard_id,
                           .has_xattrs = xattrs != nullptr,
                           .xattrs = xattrs ? *xattrs : spdk_blob_xattr_opts{},
                           .cb_fn = std::move(cb_fn), .arg = arg};
  spdk_blob_opts_init(&opts, sizeof(opts));
  opts.num_clusters = size / spdk_bs_get_cluster_size(bs);
  opts.thin_provision = false;
  opts.use_extent_table = false;
  if (ctx->has_xattrs) {
      opts.xattrs = ctx->xattrs;
  }
  spdk_bs_create_blob_ext(bs, &opts, make_create_done, ctx);
}

inline void open_rolling_blob(spdk_blob_id blob_id, struct spdk_blob_store *bs, struct spdk_io_channel *channel,
                        make_rblob_complete cb_fn, void* arg){
  auto shard_id = core_sharded::get_core_sharded().this_shard_id();
  struct make_rblob_ctx* ctx = new make_rblob_ctx{.bs = bs, .channel = channel,
      .shard_id = shard_id, .cb_fn = std::move(cb_fn), .arg = arg};

  SPDK_DEBUGLOG(blob_log, "open rolling blob in shard %u\n", shard_id);
  spdk_bs_open_blob(bs, blob_id, make_open_done, ctx);
}

inline struct rolling_blob* make_rolling_blob(struct spdk_blob_store *bs, struct spdk_io_channel *channel,
                        struct spdk_blob* blob){
  uint64_t blob_size = spdk_blob_get_num_clusters(blob) * spdk_bs_get_cluster_size(bs);
  struct rolling_blob* rblob = new rolling_blob(blob, channel, blob_size);
  return rblob;
}
