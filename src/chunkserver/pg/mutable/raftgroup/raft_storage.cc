// SPDX-License-Identifier: MulanPSL-2.0

#include "raft.h"

#include "localstore/kvstore/kv_store.h"
#include "spdk/log.h"

#include <sstream>

void raft_server_t::raft_disk_append_entries(raft_index_t first, raft_index_t last, utils::context* complete)
{
    const auto task = _core.log().begin_append(first, last);
    if (!task) {
        complete->complete(-EIO);
        return;
    }
    const auto config_index = _configuration_manager.get_last_node_configuration().get_index();
    if (config_index < first || config_index > last) {
        _log->disk_append(*task, complete);
        return;
    }
    auto write = [this, task = *task, complete](int rc) {
        if (rc) {
            _log->fail_append(rc);
            complete->complete(advance_log_write(task, rc));
        } else {
            _log->disk_append(task, complete);
        }
    };
    if (_configuration_manager.save_node_configuration())
        wait_for_hard_state(std::move(write));
    else
        write(-EIO);
}

int raft_server_t::advance_log_write(raft::log_write_task task, int status)
{
    if (!_core.log().advance(task, status == 0) && status == 0)
        return -EAGAIN;
    return status;
}

int raft_server_t::raft_log_truncate(raft_index_t index, log_op_complete done, void* arg)
{
    const auto task = _core.log().begin_truncate(index, _core.commit_index());
    if (!task) {
        done(arg, -EAGAIN);
        return 0;
    }
    _driver_work.begin();
    return _log->log_truncate(task->first,
      [this, keep_alive = shared_from_this(), task = *task, done = std::move(done)](void* data, int rc) {
          done(data, advance_log_write(task, rc));
          _driver_work.finish();
      }, arg);
}

void raft_server_t::wait_for_hard_state(std::function<void(int)> done)
{
    _driver_work.begin();
    _kv->on_pending_commit([this, keep_alive = shared_from_this(), done = std::move(done)](int rc) {
        done(rc);
        _driver_work.finish();
    });
}

void raft_server_t::clear_persistent_state(kvstore& store, uint64_t pool, uint64_t pg,
                                          std::function<void(int)> done, bool force)
{
    bool changed = false;
    for (const auto* suffix : {"term", "vote_for", "node_cfg", "lapply_idx", "snapshot_boundary"}) {
        auto key = persistent_key(pool, pg, suffix);
        if (force || store.get(key)) {
            store.remove(std::move(key));
            changed = true;
        }
    }
    if (changed)
        store.on_pending_commit(std::move(done));
    else
        done(0);
}

std::string raft_server_t::snapshot_boundary_key() const
{
    return persistent_key("snapshot_boundary");
}

void raft_server_t::persist_snapshot_boundary(raft_index_t index, raft_term_t term,
                                              raft::snapshot_marker phase, std::function<void(int)> done)
{
    _kv->put(snapshot_boundary_key(), std::to_string(index) + " " +
             std::to_string(term) + " " + std::to_string(static_cast<int>(phase)));
    wait_for_hard_state(std::move(done));
}

void raft_server_t::finish_snapshot_reset(raft_index_t index, raft_term_t term,
                                           std::function<void(int)> done)
{
    _log->set_disk_log_index(index,
      [this, index, term, done = std::move(done)](void*, int rc) mutable {
          if (rc) {
              done(rc);
              return;
          }
          storage_flush(core_sharded::get_core_sharded().this_shard_id(),
            [this, index, term, done = std::move(done)](int flush_rc) mutable {
                if (flush_rc || raft_get_op_state() == raft_op_state::RAFT_DOWN ||
                    raft_get_op_state() == raft_op_state::RAFT_DELETE) {
                    done(flush_rc ? flush_rc : -ECANCELED);
                    return;
                }
                persist_snapshot_boundary(index, term, raft::snapshot_marker::complete,
                  [this, index, term, done = std::move(done)](int durable_rc) {
                      if (!durable_rc) {
                          set_index_after_snapshot(index, term);
                      }
                      done(durable_rc);
                  });
            });
      }, nullptr);
}

void raft_server_t::set_index_after_snapshot(raft_index_t index, raft_term_t term)
{
    const auto first_cached = _log->first_log_in_cache();
    const auto last_cached = _log->get_last_cache_entry();
    if (first_cached <= last_cached)
        _log->raft_write_entry_finish(first_cached, last_cached, err::PG_NOT_LEADER);
    _log->log_clear();
    _log->clear_entry_queue(err::PG_NOT_LEADER);
    _core.log().restore(index);
    _core.restore_snapshot_boundary(index, term);
    _log->set_next_idx(index + 1);
}

void raft_server_t::persist_observed_term()
{
    const auto pending = _core.take_term_write();
    if (!pending)
        return;

    // A retry must preserve any vote chosen since observing this term.
    save_current_term(pending->term);
    save_vote_for(pending->vote);
    wait_for_hard_state([this, task = *pending](int rc) {
        _core.advance_term_write(task, rc == 0);
    });
}

int raft_server_t::raft_set_current_term(const raft_term_t term)
{
    if (_core.term() < term) {
        _core.observe_term(term);
        _core.restore_vote(-1);
        persist_observed_term();
    }
    return 0;
}

void raft_server_t::load(raft_node_id_t current_node, raft_complete cb_fn, void *arg,
  int raft_heartbeat_period_time_msec, int  raft_lease_time_msec, int  raft_election_timeout_msec){

    auto finish_load = [this, current_node, cb_fn = std::move(cb_fn),
      raft_heartbeat_period_time_msec, raft_lease_time_msec, raft_election_timeout_msec](void* arg, int rc) {
        if (rc) {
            cb_fn(arg, rc);
            return;
        }

        _core.log().restore(_log->get_next_idx() - 1);
        load_current_term();
        load_vote_for();
        // A durable log entry may never have reached a quorum. Recover only
        // the committed prefix proven by the applied checkpoint and log trim.
        const auto compacted = std::max<raft_index_t>(0, _log->log_get_base_index() - 1);
        const auto prefix = raft::core::recoverable_prefix(
            raft_get_current_idx(), compacted, load_last_apply_index());
        if (!prefix) {
            cb_fn(arg, -EUCLEAN);
            return;
        }
        if (!_configuration_manager.load_node_configuration(stable_log_index(), compacted, *prefix)) {
            SPDK_WARNLOG("load_node_configuration failed\n");
            cb_fn(arg, -EUCLEAN);
            return;
        }
        update_nodes_stat(_configuration_manager.get_last_node_configuration());
        raft_set_commit_idx(*prefix);
        set_last_applied_idx_after_load(*prefix);

        raft_set_nodeid(current_node);
        SPDK_INFOLOG(pg_group, "raft load done. in pg %lu.%lu _node_id %d, _current_idx %lu _current_term %lu _voted_for %d \
                _commit_idx %lu _last_applied_idx %ld _node_id %d\n",
                _pool_id, _pg_id, _node_id, raft_get_current_idx(), _core.term(), _core.vote(), _core.commit_index(),
                raft_get_last_applied_idx(), _node_id);
        configure_timeouts(raft_heartbeat_period_time_msec, raft_lease_time_msec, raft_election_timeout_msec);
        // raft_set_op_state(raft_op_state::RAFT_ACTIVE);
        cb_fn(arg, 0);
    };
    _log->load([this, finish_load = std::move(finish_load)](void* arg, int rc) mutable {
        if (rc) {
            finish_load(arg, rc);
            return;
        }

        const auto marker = _kv->get(snapshot_boundary_key());
        if (!marker) {
            finish_load(arg, 0);
            return;
        }

        std::istringstream input(*marker);
        raft_index_t index{};
        raft_term_t term{};
        int phase{};
        if (!(input >> index >> term >> phase) || !(input >> std::ws).eof()) {
            finish_load(arg, -EUCLEAN);
            return;
        }
        switch (raft::core::plan_snapshot_reload(index, term, static_cast<raft::snapshot_marker>(phase),
                                                 _log->get_next_idx(), _log->log_get_base_index())) {
        case raft::snapshot_reload::invalid:
            finish_load(arg, -EUCLEAN);
            return;
        case raft::snapshot_reload::request_snapshot:
            // Some objects can contain newer data. Fence the replica until retransmission.
            _core.begin_snapshot_receive(index, term);
            finish_load(arg, 0);
            return;
        case raft::snapshot_reload::reset_log:
            // Complete snapshot data was flushed before the log reset marker.
            _core.begin_snapshot_receive(index, term);
            finish_snapshot_reset(index, term,
              [finish_load = std::move(finish_load), arg](int reset_rc) { finish_load(arg, reset_rc); });
            return;
        case raft::snapshot_reload::restore_boundary:
            _log->restore_snapshot_floor(index);
            _core.restore_snapshot_boundary(index, term);
            finish_load(arg, 0);
            return;
        }
    }, arg);
}
