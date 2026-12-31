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
#include "localstore/core/blob_types.h"
#include "localstore/core/blob_manager.h"
#include "runtime/memory/buffer_pool.h"
#include "log_entry.h"
#include "runtime/core_sharded.h"
#include "runtime/units.h"
#include "runtime/varint.h"
#include "runtime/utils.h"
#include "runtime/observability/io_metrics.h"
#include "pg/mutable/raftgroup/raft_metrics.h"

#include <spdk/blob.h>
#include <spdk/blob_bdev.h>
#include <spdk/env.h>
#include <spdk/event.h>
#include <spdk/string.h>

#include <absl/container/flat_hash_map.h>
#include <vector>
#include <utility>
#include <errno.h>
#include <algorithm>
#include <string>
#include <sstream>
#include <chrono>

class disk_log;

using log_op_complete = std::function<void (void *arg, int rberrno)>;
using log_op_with_entry_complete = std::function<void (void *arg, std::vector<log_entry_t>&&, int rberrno)>;

//blob使用空间率超过此值，会触发trim
constexpr float  TRIM_TRIGGER_PERCENTAGE  =  0.5;
//此值为一次trim掉blob总空间的比例
constexpr float  TRIM_PERCENTAGE  =  0.2;

struct log_append_ctx {
  std::vector<std::tuple<uint64_t,uint64_t,uint64_t,uint64_t>> idx_pos;
  std::vector<spdk_buffer> headers;
  buffer_list bl;

  log_op_complete cb_fn;
  void* arg;
  disk_log* log;
  std::chrono::steady_clock::time_point blob_io_started_at;
};

struct log_read_ctx {
  buffer_list bl;
  std::vector<log_entry_t> entries;

  uint64_t start_index;
  uint64_t end_index;

  log_op_with_entry_complete cb_fn;
  void* arg;
};

struct log_op_ctx {
  log_op_complete cb_fn;
  void* arg;
};

class disk_log {
    friend struct disk_log_trim_test_peer;
    static constexpr uint64_t header_size = 4_KB;

public:
    explicit disk_log(std::unique_ptr<localstore::log_store> log) : _rblob(std::move(log)) {}

    void set_trim_notifier(std::function<void()> notify) {
        if (_trim_stopped) return;
        _notify_trim = std::move(notify);
        request_trim();
    }

    int append_error() const noexcept { return _append_error; }

    void append(std::vector<log_entry_t>& entries, log_op_complete cb_fn, void* arg) {
        if (_append_error) {
            cb_fn(arg, _append_error);
            return;
        }
        const auto prepare_started_at = std::chrono::steady_clock::now();
        struct log_append_ctx* ctx = new log_append_ctx{ .cb_fn = cb_fn, .arg = arg, .log = this};

        uint64_t pos = _rblob->front_pos();
        for (auto& entry : entries) {
            auto sbuf = buffer_pool_get();
            if (!sbuf.get_buf()) {
                SPDK_ERRLOG("log append buffer pool exhausted. index:%lu\n", entry.index);
                for (auto header : ctx->headers) {
                    buffer_pool_put(header);
                }
                delete ctx;
                cb_fn(arg, -ENOMEM);
                return;
            }
            EncodeLogHeader(sbuf, entry);

            // 注意：append时，entry.data是从外面传进来的，而header是在本函数中申请的。
            //      所以在回调函数中回收这些，并不回收后面的buffer_list
            ctx->headers.emplace_back(sbuf);
            ctx->bl.append_buffer(sbuf);
            ctx->bl.append_buffer(entry.data);
            /// NOTE: 这个vector是写完之后要往map里保存的，从raft_index到rblob中pos和size的映射，
            ///    为了方便读取，这里保存的size，是包括了header长度(4_KB)和数据长度的。
            ctx->idx_pos.emplace_back(entry.index, pos, entry.size + 4_KB, entry.term_id);
            pos += (entry.size + 4_KB);
        }

        observability::observe_stage(
          "raft", "log_prepare",
          std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - prepare_started_at).count(),
          0);
        observability::observe_raft_log_batch(ctx->bl.bytes());

        ctx->blob_io_started_at = std::chrono::steady_clock::now();
        const auto blob_submit_started_at = std::chrono::steady_clock::now();
        _rblob->append(ctx->bl, log_append_done, ctx);
        observability::observe_stage(
          "raft", "log_blob_submit",
          std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - blob_submit_started_at).count(),
          0);
    }

    // TODO(sunyifang): 改成用reader类来读，因为有些状态是只属于本次读取的。
    void read(uint64_t index, log_op_with_entry_complete cb_fn, void* arg) {
        read(index, index, cb_fn, arg);
    }

    // 读取范围 [start_index, end_index]，包括 end_index 在内也会读到
    void read(uint64_t start_index, uint64_t end_index, log_op_with_entry_complete cb_fn, void* arg) {
        struct log_read_ctx* ctx;

        if (end_index < start_index) {
            SPDK_ERRLOG("end_index litter than start_index. start:%lu end:%lu\n", start_index, end_index);
            cb_fn(arg, {}, -EINVAL);
            return;
        }

        auto start_it = _index_map.find(start_index);
        auto end_it = _index_map.find(end_index);
        if (start_it == _index_map.end() || end_it == _index_map.end()) {
            SPDK_ERRLOG(
              "can not find index. start:%lu end:%lu lowest:%lu highest:%lu map_size:%lu\n",
              start_index,
              end_index,
              _lowest_index,
              _highest_index,
              _index_map.size());
            cb_fn(arg, {}, -EINVAL);
            return;
        }

        auto [pos, size, _] = start_it->second;
        start_it++;
        end_it++;
        for (auto it = start_it; it != end_it; it++) {
            size += it->second.size;
        }

        if (size == 0 || size % 4096 != 0) {
            SPDK_ERRLOG("invalid log read size:%lu start:%lu end:%lu\n", size, start_index, end_index);
            cb_fn(arg, {}, -EINVAL);
            return;
        }

        ctx = new log_read_ctx{ .cb_fn = cb_fn, .arg = arg};
        ctx->start_index = start_index;
        ctx->end_index = end_index;
        ctx->bl = std::move(make_buffer_list(size / 4096));
        if (ctx->bl.bytes() < size) {
            SPDK_ERRLOG("log read buffer pool exhausted. start:%lu end:%lu size:%lu got:%lu\n",
                        start_index, end_index, size, ctx->bl.bytes());
            free_buffer_list(ctx->bl);
            delete ctx;
            cb_fn(arg, {}, -ENOMEM);
            return;
        }
        // 注意:read的时候，buffer_list整体都是在这里申请的。
        //     其中header部分在decode后马上就free了，而data部分会放在log_entry.data中返回给调用者
        _rblob->read(pos, size, ctx->bl, log_read_done, ctx);
    }

    void stop(log_op_complete cb_fn, void* arg) {
        _trim_stopped = true;
        _notify_trim = {};
        auto close = [this, done = std::move(cb_fn), arg] {
            _rblob->close([done](void* arg, int rc) {
                SPDK_NOTICELOG("disklog stop\n");
                done(arg, rc);
            }, arg);
        };
        if (_trim_in_flight) {
            _after_trim = std::move(close);
        } else {
            close();
        }
    }

    //删除blob
    void remove_blob(uint32_t shard, log_op_complete cb_fn, void* arg) {
        _rblob->remove_blob(shard, std::move(cb_fn), arg);
    }

    uint64_t get_term_id(uint64_t index) {
        if (auto it = _index_map.find(index); it != _index_map.end()) {
            return it->second.term_id;
        }
        return 0;
    }

private:
    // 传进rolling_blob的回调函数
    static void log_append_done(void *arg, rblob_rw_result result, int rc) {
        auto* ctx = static_cast<log_append_ctx*>(arg);
        if (rc) {
            finish_append(ctx, result, rc);
            return;
        }
        storage_flush(core_sharded::get_core_sharded().this_shard_id(),
                      [ctx, result](int flush_rc) { finish_append(ctx, result, flush_rc); });
    }

    static void finish_append(void *arg, rblob_rw_result result, int rberrno) {
        struct log_append_ctx* ctx = (struct log_append_ctx*)arg;

        observability::observe_stage(
          "raft", "log_blob_io",
          std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - ctx->blob_io_started_at).count(),
          rberrno);

        if (rberrno) {
            ctx->log->_append_error = rberrno;
            SPDK_ERRLOG("log append fail. start:%lu len:%lu error:%s\n", result.start_pos, result.len, spdk_strerror(rberrno));
            for (auto header : ctx->headers) {
                buffer_pool_put(header);
            }
            ctx->cb_fn(ctx->arg, rberrno);
            delete ctx;
            return;
        }

        // 回收header
        for (auto header : ctx->headers) {
            buffer_pool_put(header);
        }

        // 保存每个index到pos和size的映射
        for (auto [idx, pos, size, term_id] : ctx->idx_pos) {
            SPDK_DEBUGLOG(disk_log, "++++ disk log append: index %lu pos %lu term_id %lu size %lu\n", idx, pos, term_id, size);
            ctx->log->maybe_index(idx, log_position{pos, size, term_id});
        }

        ctx->log->request_trim();
        ctx->cb_fn(ctx->arg, 0);
        delete ctx;
    }

    static void log_read_done(void *arg, rblob_rw_result result, int rberrno) {
        struct log_read_ctx* ctx = (struct log_read_ctx*)arg;

        if (rberrno) {
            SPDK_ERRLOG("log append start_index:%lu end_index:%lu (rblob pos:%lu len:%lu) read failed:%s\n",
                        ctx->start_index, ctx->end_index, result.start_pos, result.len, spdk_strerror(rberrno));
            free_buffer_list(ctx->bl);
            ctx->cb_fn(ctx->arg, {}, rberrno);
            delete ctx;
            return;
        }

        auto index_size = ctx->end_index - ctx->start_index + 1;
        ctx->entries.reserve(index_size);
        for (uint64_t i = 0; i < index_size; i++) {
            ctx->entries.emplace_back();
            auto& entry = ctx->entries[i];

            spdk_buffer sbuf = ctx->bl.pop_front();
            sbuf.reset();
            DecodeLogHeader(sbuf, entry);
            buffer_pool_put(sbuf);

            buffer_list&& bl = ctx->bl.pop_front_list(entry.size / 4096);
            entry.data = bl;
        }

        if (ctx->bl.bytes()) {
            SPDK_ERRLOG("bl remain byutes:%lu\n", ctx->bl.bytes());
            free_buffer_list(ctx->bl);
        }
        ctx->cb_fn(ctx->arg, std::move(ctx->entries), 0);
        delete ctx;
    }

public:
    bool run_scheduled_trim() {
        _trim_queued = false;
        if (!_notify_trim || _trim_in_flight || !trim_needed()) return false;
        ++_polls_count;
        const bool retain_window = _trim_index - _lowest_index > 1500;
        const auto end = retain_window ? _trim_index - 1000 :
          std::min(_trim_index, get_near_up_index(_rblob->get_trim_pos(TRIM_PERCENTAGE)));
        if (end < _lowest_index || !_index_map.contains(end)) return false;

        SPDK_INFOLOG(disk_log, "do trim [%lu, %lu]\n", _lowest_index, end);
        _trim_in_flight = true;
        ++_trims_count;
        trim_back(_lowest_index, end, [this](void*, int) {
            _trim_in_flight = false;
            if (_after_trim) {
                auto close = std::exchange(_after_trim, {});
                close();
                return;
            }
            // Re-evaluate after success, busy, or failure. The Shard's
            // next bounded pass retries it even without a new Raft event.
            request_trim();
        }, nullptr);
        return true;
    }

    /**
     * trim范围 [start_index, end_index]，包括 end_index 在内也会读到
     */
    void trim_back(uint64_t start_index, uint64_t end_index, log_op_complete cb_fn, void* arg) {
        if (end_index < start_index) {
            SPDK_ERRLOG("end_index little than start_index. start:%lu end:%lu\n", start_index, end_index);
            cb_fn(arg, -EINVAL);
            return;
        }
        auto start_it = _index_map.find(start_index);
        auto end_it = _index_map.find(end_index);
        if (start_it == _index_map.end() || end_it == _index_map.end()) {
            SPDK_ERRLOG("can not find index. start:%lu end:%lu\n", start_index, end_index);
            cb_fn(arg, -EINVAL);
            return;
        }

        end_it++;
        uint64_t trim_length = 0;
        for (auto it = start_it; it != end_it; it++) {
            trim_length += it->second.size;
        }

        // 处理 disklog 中保存的数据
        _rblob->trim_back(trim_length, [this, end_index, done = std::move(cb_fn)](void* arg, int rc) {
            if (!rc) {
                _index_map.erase(_index_map.begin(), _index_map.upper_bound(end_index));
                _lowest_index = end_index + 1;
            }
            done(arg, rc);
        }, arg);
    }

    /* 截断start_index（包括start_index）之后的log */
    void truncate(uint64_t start_index, log_op_complete cb_fn, void* arg){
        auto start_it = _index_map.find(start_index);
        auto end_it = _index_map.end();

        if(start_it == _index_map.end()){
            SPDK_ERRLOG("can not find index :%lu \n", start_index);
            cb_fn(arg, -EINVAL);
            return;
        }

        uint64_t trim_length = 0;
        for (auto it = start_it; it != end_it; it++) {
            trim_length += it->second.size;
        }

        // 处理 disklog 中保存的数据
        _rblob->trim_front(trim_length, [this, start_index, done = std::move(cb_fn)](void* arg, int rc) mutable {
            if (rc) {
                done(arg, rc);
                return;
            }
            storage_flush(core_sharded::get_core_sharded().this_shard_id(),
              [this, start_index, done = std::move(done), arg](int flush_rc) {
                  if (flush_rc) {
                      _append_error = flush_rc;
                  } else {
                      _index_map.erase(_index_map.lower_bound(start_index), _index_map.end());
                      _highest_index = start_index - 1;
                      request_trim();
                  }
                  done(arg, flush_rc);
              });
        }, arg);
    }

    void advance_trim_index(uint64_t index) {
        if (_trim_index >= index) return;
        _trim_index = index;
        request_trim();
    }

    std::string dump_state() {
      std::stringstream sstream;
      sstream << "\nlowest_index:" << _lowest_index
              << " apply_index:" << _trim_index
              << " highest_index:" << _highest_index
              << "\nhold:" << _highest_index - _lowest_index + 1
              << " index_map size:" << _index_map.size()
              << "\nindex_map begin:" << _index_map.begin()->first
              << " index_map rbegin:" << _index_map.rbegin()->first
              << " _polls_count:" << _polls_count
              << " _trims_count:" << _trims_count
              << "\nrblob state:" << _rblob->dump_state()
              << std::endl;
      return sstream.str();
    }

    uint64_t get_lowest_index(){
        return _lowest_index;
    }

    uint64_t get_highest_index(){
        return _highest_index;
    }
    /*
     * follower节点在接收完leader的快照后，才能调用
     * index之前（包括index）的对象都是通过快照发过来的，没有log，相当于在index的位置做了一个快照，
     * index之前（包括index）的log可以trim掉了。但根据raft协议，这里follower都需要通过snapshot恢复数据了，log
     * 中index（包括index）之后的数据（正常情况下不应该有数据）也需要删除了
     */
    void restore_snapshot_floor(uint64_t index) {
        if (_index_map.empty()) {
            _lowest_index = index + 1;
            _highest_index = index;
        }
        advance_trim_index(index);
    }

    void set_index(uint64_t index, log_op_complete cb_fn, void* arg){
        auto trim_done = [this, cb_fn = std::move(cb_fn), index](void *arg, int rberrno){
            if (!rberrno) {
                _lowest_index = index + 1;
                _trim_index = index;
                _highest_index = index;
            }
            cb_fn(arg, rberrno);
        };

        if(_index_map.empty()){
            trim_done(arg, 0);
        }else{
            trim_back(_lowest_index, _highest_index, std::move(trim_done), arg);
        }
    }


    void load(log_op_complete cb_fn, void* arg){
        auto check_data = [this](buffer_list &bl, uint64_t pos) -> std::tuple<bool, uint64_t, uint64_t> {
            auto bytes = bl.bytes();
            size_t i = 0;

            while(i < bytes){
                log_entry_t entry;
                spdk_buffer sbuf = bl.pop_front();
                sbuf.reset();
                DecodeLogHeader(sbuf, entry);
                buffer_pool_put(sbuf);

                /* 任期不能为0. 任期为0，表示这条log为空，或者是错误的 */
                if(entry.term_id == 0){
                    SPDK_INFOLOG(disk_log, "invalid log entry, pos %lu\n", pos);
                    return std::make_tuple(false, i, 0);
                }

                /*
                 *  header固定大小是4096
                 *
                 */
                if(entry.size > bytes - i - 4_KB){
                    SPDK_INFOLOG(disk_log, "incomplete log entry, pos %lu\n", pos);
                    //剩余大小不足以解析出data
                    return std::make_tuple(true, i, entry.size + 4_KB);
                }
                auto data_bl = bl.pop_front_list(entry.size / 4096);
                free_buffer_list(data_bl);
                log_position log_pos{.pos = pos, .size = entry.size + 4_KB, .term_id = entry.term_id};
                SPDK_INFOLOG(disk_log, "--- disk log load: index %lu pos %lu term_id %lu size %lu\n", entry.index, pos, log_pos.term_id, log_pos.size);
                maybe_index(entry.index, std::move(log_pos));
                pos += entry.size + 4_KB;
                i += entry.size + 4_KB;
            }
            return std::make_tuple(true, i, 0);
        };

        auto load_done = [this, cb_fn = std::move(cb_fn)](void *arg, int rberrno){
            auto it = _index_map.begin();
            if(it != _index_map.end()){
                _lowest_index = it->first;
            }
            SPDK_INFOLOG(disk_log, "disk log load done, _lowest_index %lu _highest_index %lu\n", _lowest_index, _highest_index);

            if(rberrno != 0){
                SPDK_ERRLOG("disk log load failed:%s\n", spdk_strerror(rberrno));
                cb_fn(arg, rberrno);
                return;
            }
            cb_fn(arg, 0);
        };

        SPDK_INFOLOG(disk_log, "in disk log load, _lowest_index %lu _highest_index %lu\n", _lowest_index, _highest_index);
        _rblob->recover_legacy(std::move(check_data), std::move(load_done), arg);
    }
private:
    std::unique_ptr<localstore::log_store> _rblob;
    std::function<void()> _notify_trim;
    std::function<void()> _after_trim;
    bool _trim_queued{};
    bool _trim_in_flight{};
    bool _trim_stopped{};
    uint64_t _polls_count = 0;
    uint64_t _trims_count = 0;

    uint64_t _lowest_index = 1; //只有trim_back和set_index时候会改
    uint64_t _trim_index = 1;
    int _append_error = 0;
    uint64_t _highest_index = 0;
    struct log_position {
        uint64_t pos;
        uint64_t size; // data.size + header size(4_KB)
        uint64_t term_id;
    };
    std::map<uint64_t, log_position> _index_map;

private:
    bool trim_needed() const {
        return !_index_map.empty() && _trim_index >= _lowest_index &&
          (_trim_index - _lowest_index > 1500 || _rblob->should_trim(TRIM_TRIGGER_PERCENTAGE));
    }

    void request_trim() {
        if (!_notify_trim || _trim_queued || _trim_in_flight || !trim_needed()) return;
        _notify_trim();
        _trim_queued = true;
    }

    void maybe_index(uint64_t index, log_position&& log_pos) {
        _highest_index = std::max(_highest_index, index);
        _index_map.emplace(index, std::move(log_pos));
    }

    //获取最接近且大于等于pos位置的index
    uint64_t get_near_up_index(uint64_t pos){
        auto it =  _index_map.begin();
        while(it != _index_map.end()){
            if(it->second.pos >= pos){
                break;
            }
            it++;
        }
        if(it == _index_map.end() && !_index_map.empty()){
            it--;
        }
        if(it != _index_map.end()){
            return it->first;
        }
        return 0;
    }
};

using make_disklog_complete = std::function<void (void *arg, struct disk_log* dlog, int rberrno)>;

void make_disk_log(uint32_t shard_id, std::string pg, make_disklog_complete, void* arg);
disk_log* make_disk_log(uint32_t shard_id, struct spdk_blob* blob);
