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
/**
 * Copyright (c) 2013, Willem-Hendrik Thiart
 * Use of this source code is governed by a BSD-style license that can be
 * found in the raft/LICENSE file.
 */
#pragma once
#include <limits>
#include <cstring>

#include "raft_cache.h"

#include "pg/mutable/raftgroup/disk_log.h"
#include "runtime/memory/spdk_buffer.h"

class raft_log
{
public:
    raft_log(disk_log* log)
    : _log(log)
    , _max_applied_entry_num_in_cache(500) {}

    ~raft_log(){
        delete _log;
        _log = nullptr;
    }

    void cache_entry(std::shared_ptr<raft::entry> entry, utils::context* complete) {
        _entries.add(std::move(entry), complete);
    }


    log_entry_t raft_entry_to_log_entry(const raft::entry& raft_entry) {
        log_entry_t entry;

        entry.index = raft_entry.index;
        entry.term_id = raft_entry.term;
        const auto data_size = raft_entry.payload.size();
        entry.size = utils::align_up<uint64_t>(data_size, 4096);
        entry.type = raft_entry.type;
        entry.meta = raft_entry.metadata;

        const auto& datastr = raft_entry.payload;
        entry.data = make_buffer_list(entry.size / 4096);
        uint64_t copied = 0;
        for (auto sbuf : entry.data) {
            const auto bytes = std::min<uint64_t>(4096, data_size - copied);
            if (bytes != 0) {
                sbuf.append(datastr.data() + copied, bytes);
                copied += bytes;
            }

            // Only the tail of a partial 4 KiB buffer is padding.  Avoid
            // clearing a complete buffer before copying an already aligned
            // payload; the previous order performed an unnecessary full-size
            // memset for every normal 4 MiB object write.
            if (bytes < sbuf.size()) {
                std::memset(sbuf.get_buf() + bytes, 0, sbuf.size() - bytes);
            }
        }
        return entry;
    }

    void disk_append(raft_index_t first, raft_index_t last, std::function<void(int)> done);

    raft::entry log_entry_to_raft_entry(log_entry_t& log_entry){
        raft::entry raft_entry;
        raft_entry.term = log_entry.term_id;
        raft_entry.index = log_entry.index;
        raft_entry.type = log_entry.type;
        raft_entry.metadata = std::move(log_entry.meta);
        std::string data;
        data.reserve(log_entry.data.bytes());
        for (auto sbuf : log_entry.data){
            data.append(sbuf.get_buf(), sbuf.size());
        }
        raft_entry.payload = std::move(data);
        return raft_entry;
    }

    using log_read_complete = std::function<void (std::vector<raft::entry>&&, int rberrno)>;
    void disk_read(raft_index_t start_idx, raft_index_t end_idx, log_read_complete cb_fn){
        SPDK_INFOLOG(pg_group, "start_idx:%lu end_idx:%lu.\n", start_idx, end_idx);
        _log->read(
            start_idx,
            end_idx,
            [this, cb_fn = std::move(cb_fn)](void *, std::vector<log_entry_t> &&entries, int rberrno)
            {
                if (rberrno != 0) {
                    SPDK_ERRLOG(
                      "after disk_read failed, rberrno:%d entries:%lu base:%lu highest:%lu cache_first:%lu cache_last:%lu\n",
                      rberrno,
                      entries.size(),
                      _log->get_lowest_index(),
                      _log->get_highest_index(),
                      first_log_in_cache(),
                      get_last_cache_entry());
                } else {
                    SPDK_INFOLOG(pg_group, "after disk_read, rberrno: %d, entry size: %lu\n", rberrno, entries.size());
                }
                std::vector<raft::entry> raft_entries;
                if (rberrno != 0)
                {
                    cb_fn({}, rberrno);
                    return;
                }
                for (auto &entry : entries)
                {
                    raft_entries.emplace_back(log_entry_to_raft_entry(entry));
                    free_buffer_list(entry.data);
                }

                cb_fn(std::move(raft_entries), rberrno);
            },
            nullptr);
    }

    int append_error() const noexcept {
        return _metadata_error ? _metadata_error : (_log ? _log->append_error() : 0);
    }
    void fail_append(int error) noexcept { _metadata_error = error; }

    bool disk_get_term(raft_index_t idx, raft_term_t& term){
        auto _term = _log->get_term_id(idx);
        if(_term == 0){
            return false;
        }
        term = _term;
        return true;
    }

    /** Get an array of entries from this index onwards.
     * This is used for batching.
     */
    void log_get_from_idx(raft_index_t idx, std::vector<std::shared_ptr<raft::entry>> &entrys)
    {
        _entries.get_upper(idx, entrys);
    }

    void log_get_from_idx(raft_index_t idx, int num, std::vector<std::shared_ptr<raft::entry>> &entrys)
    {
        return _entries.get(idx, num, entrys);
    }

    std::shared_ptr<raft::entry> log_get_at_idx(raft_index_t idx)
    {
        return _entries.get(idx);
    }

    raft_index_t first_log_in_cache(){
        auto entry = _entries.get_first_entry();
        if(!entry)
            return std::numeric_limits<raft_index_t>::max();
        return entry->index;
    }

    void log_clear()
    {
        _entries.clear();
    }

    void log_destroy(struct spdk_blob_store *bs, log_op_complete cb_fn, void* arg){
        SPDK_INFOLOG(pg_group, "remove log blob\n");

        _log->remove_blob(bs, std::move(cb_fn), arg);
    }
  
    //截断idx（包含）之后的log entry
    void truncate_disk(raft_index_t idx, log_op_complete done, void* arg) {
        _log->truncate(idx, std::move(done), arg);
    }

    raft_index_t log_get_base_index()
    {
        return _log->get_lowest_index();
    }

    raft_term_t log_get_base_term()
    {
        return _log->get_term_id(_log->get_lowest_index());
    }

    raft_index_t get_last_cache_entry(){
        return _entries.get_last_cache_entry();
    }

    void raft_write_entry_finish(raft_index_t start_idx, raft_index_t end_idx, int result){
        _entries.complete_entry_between(start_idx, end_idx, result);
    }

    void remove_entry_between(raft_index_t start_idx, raft_index_t end_idx){
        _entries.remove_entry_between(start_idx, end_idx);
    }

    entry_cache& get_entry_cache(){
        return _entries;
    }

    /// TODO: Remove this cast once raft_index_t is changed to uint64_t.
    /// The cast is needed because advance_trim_index expects uint64_t.
    void set_trim_index(raft_index_t index) {
        _log->advance_trim_index((uint64_t)index);
    }

    void set_applied_index(raft_index_t last_applied_idx, raft_index_t idx) {
        auto first_entry_idx = first_log_in_cache();
        if(first_entry_idx > last_applied_idx + 1){
            //说明raft启动时没有加载未apply的日志到cache
            SPDK_INFOLOG(pg_group, "first entry: %ld in cache > last_applied_idx + 1: %ld\n",
                               first_log_in_cache(), last_applied_idx + 1);
            return;
        }
        uint32_t applied_num = last_applied_idx - first_entry_idx + 1;
        SPDK_DEBUGLOG(pg_group, "apply [%ld, %ld], applied_num: %u, _max_applied_entry_num_in_cache: %u first_entry_idx: %ld\n",
                            last_applied_idx + 1, idx, applied_num, _max_applied_entry_num_in_cache, first_entry_idx);
        if(applied_num + idx - last_applied_idx > _max_applied_entry_num_in_cache){
            auto remove_size = applied_num + idx - last_applied_idx - _max_applied_entry_num_in_cache;
            auto end_remove_idx = first_entry_idx + remove_size - 1;
            SPDK_DEBUGLOG(pg_group, "remove entry [%ld, %ld] from cache\n", first_entry_idx, end_remove_idx);
            get_entry_cache().remove_entry_between(first_entry_idx, end_remove_idx);
        }
    }


    void set_trim_notifier(std::function<void()> notify) {
        _log->set_trim_notifier(std::move(notify));
    }

    bool run_scheduled_trim() {
        return _log->run_scheduled_trim();
    }

    void drain_appends(std::function<void()> done) {
        if (_inflight_appends) _appends_drained = std::move(done);
        else done();
    }

    void stop(log_op_complete cb_fn, void* arg){
        if(_log){
            _log->stop(std::move(cb_fn), arg);
        }
    }

    std::shared_ptr<raft::entry> get_entry(raft_index_t idx){
        return _entries.get(idx);
    }

    raft_index_t disk_last_index() const {
        return _log->get_highest_index();
    }

    void restore_snapshot_floor(raft_index_t index) {
        _log->restore_snapshot_floor(index);
    }

    void set_disk_log_index(raft_index_t index, log_op_complete cb_fn, void* arg){
        if (!_log) {
            cb_fn(arg, -EINVAL);
            return;
        }
        _log->set_index(index, std::move(cb_fn), arg);
    }

    void load(log_op_complete cb_fn, void* arg){
        _log->load(std::move(cb_fn), arg);
    }

private:
    disk_log* _log;
    int _metadata_error = 0;

    // raft::entry* entries;
    entry_cache  _entries;
    size_t _inflight_appends{};
    std::function<void()> _appends_drained;

    /* The maximum number of entries that have been applied in the cache */
    uint32_t _max_applied_entry_num_in_cache;
};

std::shared_ptr<raft_log> log_new(disk_log *log);
