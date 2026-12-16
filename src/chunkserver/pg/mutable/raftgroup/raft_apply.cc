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

#include "state_machine.h"
#include "raft.h"
#include "spdk/log.h"
#include "error.h"
#include "runtime/observability/io_metrics.h"
#include "pg/mutable/raftgroup/raft_metrics.h"

#include <chrono>

struct apply_complete : public state_machine_apply {
    apply_complete(raft::apply_task _task, raft_server_t* _raft, const char* _operation)
    : task(_task)
    , raft(_raft)
    , operation(_operation)
    , started_at(std::chrono::steady_clock::now()) {}

    void finish(int r) override {
        const auto idx = task.index;
        SPDK_DEBUGLOG(pg_group, "in pg %lu.%lu, apply log index %ld return %d\n",
                           raft->raft_get_pool_id(), raft->raft_get_pg_id(), idx, r);
        observability::observe_raft_stage(
          operation,
          "raft_apply",
          std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - started_at).count(),
          r);
        raft->finish_apply(task, r, proposal_result());
    }
    raft::apply_task task;
    raft_server_t* raft;
    const char* operation;
    std::chrono::steady_clock::time_point started_at;
};

void raft_server_t::finish_apply(raft::apply_task task, int result, int proposal_result)
{
    const auto previous = _core.applied_index();
    switch (_core.applied(task, result == err::E_SUCCESS)) {
    case raft::apply_result::stale:
        return;
    case raft::apply_result::advanced:
        _log->raft_write_entry_finish(task.index, task.index, proposal_result);
        _log->set_applied_index(previous, task.index);
        break;
    case raft::apply_result::failed:
        break;
    }
    _driver_work.finish();
}

void raft_server_t::persist_apply_checkpoint(raft::apply_checkpoint checkpoint)
{
    _driver_work.begin();
    auto finish = [this, checkpoint](int rc) {
        if (_core.advance_checkpoint(checkpoint, rc == 0))
            _log->set_trim_index(checkpoint.index);
        _driver_work.finish();
    };

    // Flush object mutations before publishing their applied checkpoint.
    storage_flush(core_sharded::get_core_sharded().this_shard_id(),
      [this, checkpoint, finish = std::move(finish)](int rc) mutable {
          if (rc) {
              finish(rc);
              return;
          }
          if (raft_get_op_state() == raft_op_state::RAFT_DOWN ||
              raft_get_op_state() == raft_op_state::RAFT_DELETE) {
              finish(-ECANCELED);
              return;
          }
          save_last_apply_index(checkpoint.index);
          wait_for_hard_state(std::move(finish));
      });
}

int raft_server_t::raft_apply_entry()
{
    if (raft_get_snapshot_in_progress() || _snapshot_installing || _core.snapshot_recovery_required())
        return SPDK_POLLER_IDLE;

    const auto now = utils::get_time();
    const auto ready = _core.take_apply_ready(
      now - _last_save_time > 1000 || _core.applied_index() - _core.checkpoint_index() >= 100);
    if (ready.entry)
        _driver_work.begin();
    if (ready.checkpoint) {
        _last_save_time = now;
        persist_apply_checkpoint(*ready.checkpoint);
    }
    if (!ready.entry)
        return ready.checkpoint ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;

    const auto log_idx = ready.entry->index;

    uint64_t commit_wait_us = 0;
    if (raft_take_commit_wait_us(log_idx, commit_wait_us)) {
        observability::observe_stage("raft", "raft_apply_wait", commit_wait_us, 0);
    }

    raft_get_entry_by_idx(
      log_idx,
      [this, log_idx, task = *ready.entry](std::shared_ptr<raft::entry> ety){
        if (!ety){
            SPDK_INFOLOG(pg_group, "pg %lu.%lu not find log %ld\n",
                               raft_get_pool_id(), raft_get_pg_id(), log_idx);
            finish_apply(task, -EIO);
            return;
        }
        SPDK_DEBUGLOG(pg_group, "pg %lu.%lu osd %d applying log: %ld, idx: %ld size: %u \n",
                           raft_get_pool_id(), raft_get_pg_id(),
                           raft_get_nodeid(), log_idx, ety->index, (uint32_t)ety->payload.size());

        const char* operation = "raft";
        if (ety->type == RAFT_LOGTYPE_WRITE) {
            operation = "write";
        } else if (ety->type == RAFT_LOGTYPE_DELETE) {
            operation = "delete";
        }
        apply_complete *complete = new apply_complete(task, this, operation);
        _machine->apply(std::move(ety), complete);
      });
    return SPDK_POLLER_BUSY;
}
