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
#include <assert.h>
#include <string>
#include <chrono>

#include "raft_log.h"
#include "runtime/observability/io_metrics.h"

std::shared_ptr<raft_log> log_new(disk_log* log)
{
    return std::make_shared<raft_log>(log);
}

void raft_log::disk_append(raft_index_t start_idx, raft_index_t end_idx, std::function<void(int)> done){
    const auto encode_started_at = std::chrono::steady_clock::now();
    std::vector<std::shared_ptr<raft::entry>> raft_entries;
    _entries.get_between(start_idx, end_idx, raft_entries);
    if (!_log || raft_entries.size() != static_cast<std::size_t>(end_idx - start_idx + 1)) {
        done(-EIO);
        return;
    }
    std::vector<log_entry_t> log_entries;
    log_entries.reserve(raft_entries.size());
    for (auto& raft_entry : raft_entries) {
        auto log_entry = raft_entry_to_log_entry(*raft_entry);
        if (log_entry.size > 0 && log_entry.data.bytes() < log_entry.size) {
            free_buffer_list(log_entry.data);
            for (auto& allocated : log_entries) {
                free_buffer_list(allocated.data);
            }
            done(-ENOMEM);
            return;
        }
        log_entries.emplace_back(std::move(log_entry));
    }
    observability::observe_stage(
      "raft", "log_encode",
      std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - encode_started_at).count(),
      0);
    ++_inflight_appends;
    _log->append(
        log_entries,
        [this, log_entries, done = std::move(done)](void*, int rberrno) mutable
        {
            for (auto &entry : log_entries)
            {
                free_buffer_list(entry.data);
            }
            done(rberrno);
            if (--_inflight_appends == 0 && _appends_drained) {
                auto done = std::exchange(_appends_drained, {});
                done();
            }
        },
        nullptr);
}
