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

#include "raft_error.h"
#include "pg/types.h"
#include <string.h>
#include <assert.h>
#include <chrono>
#include <limits>

/* for varags */
#include <stdarg.h>

#include "raft.h"
#include "raft_log.h"
#include "spdk/log.h"
#include "spdk/env.h"
#include "error.h"
#include "localstore/kvstore/kv_store.h"
#include "localstore/core/blob_manager.h"
#include "runtime/core_sharded.h"
#include "runtime/md5.h"
#include "runtime/observability/io_metrics.h"
#include "pg/mutable/raftgroup/raft_metrics.h"


constexpr long recovery_max_entry_num = 100;

namespace {
template <typename Entry>
void encode_entry(Entry&& entry, raft_entry_t& message)
{
    message.set_term(entry.term);
    message.set_idx(entry.index);
    message.set_type(entry.type);
    message.set_meta(std::forward<Entry>(entry).metadata);
    message.set_data(std::forward<Entry>(entry).payload);
}
}

int raft_state_to_errno(raft_op_state state){
    switch (state){
    case raft_op_state::RAFT_INIT:
        return err::PG_INITIALIZING;
    case raft_op_state::RAFT_DOWN:
        return err::PG_SHUTDOWN;
    case raft_op_state::RAFT_DELETE:
        return err::PG_DELETED;
    case raft_op_state::RAFT_ACTIVE:
        return err::E_SUCCESS;
    default:
        return err::E_SUCCESS;
    }
}

std::shared_ptr<raft_server_t> raft_new(raft_client_protocol& client,
        disk_log* log, std::shared_ptr<state_machine> sm_ptr, uint64_t pool_id, uint64_t pg_id
        , kvstore *kv, std::shared_ptr<const pg_event_handlers> events)
{
    auto raft = std::make_shared<raft_server_t>(client, std::move(log), sm_ptr,
                                               pool_id, pg_id, kv, events);
    return raft;
}

void raft_server_t::raft_set_timer()
{
    /* We couldn't initialize the time fields without the callback. */
    raft_time_t now = utils::get_time();
    raft_set_election_timer(now);
    raft_set_start_time(now);
}

int raft_server_t::raft_election_start()
{
    SPDK_WARNLOG("election starting: pool.pg %lu.%lu %d %ld, current term: %ld current index: %ld\n", _pool_id, _pg_id,
          raft_get_election_timeout_rand(), raft_get_election_timer(), raft_get_current_term(),
          raft_get_current_idx());

    return raft_become_candidate();
}

void raft_server_t::raft_become_leader()
{
    SPDK_WARNLOG("becoming leader of pg %lu.%lu at term:%ld\n", _pool_id, _pg_id, raft_get_current_term());

    if (_core.enter_leadership(_node_id))
        observability::observe_raft_leader_change(RAFT_STATE_LEADER);
    _configuration_manager.resume_change();
    raft_time_t now = utils::get_time();
    raft_set_election_timer(now);
    const auto index = raft_get_current_idx() + 1;

    auto node_func = [this, now, index](std::shared_ptr<raft_node> node){
        _core.initialize_peer_progress(node->raft_node_get_id(), _node_id, node->progress());
        if (raft_is_self(node))
            return;

        node->raft_node_set_effective_time(now);
        SPDK_INFOLOG(pg_group, "after become leader pool.pg %lu.%lu, send emptry appendentries to osd %d\n",
                _pool_id, _pg_id, node->raft_node_get_id());
        raft_send_appendentries(node, index, index);
    };
    _nodes_stat.for_all_node(std::move(node_func));

    // A committed entry from this term is required before the old suffix can
    // be applied. Bypass the normal one-batch gate for this first batch.
    auto barrier = std::make_shared<raft::entry>();
    barrier->term = raft_get_current_term();
    barrier->type = RAFT_LOGTYPE_NOOP;
    _proposals.emplace_front(std::move(barrier), nullptr);
    raft_flush();

    _send_leader_be_elected_notify();
}

void raft_server_t::_send_leader_be_elected_notify(){
    if (_events && _events->leader_elected) {
        _events->leader_elected({_core.leader(), _pool_id, _pg_id,
            _nodes_stat.get_node_ids(), _nodes_stat.get_new_node_ids(), static_cast<uint64_t>(raft_get_current_term()),
            core_sharded::get_core_sharded().this_shard_id()});
    }
}

void raft_server_t::send_pg_member_change_finished_notify(int result, std::function<void(bool)> cb) {
    if (!_events || !_events->membership_changed) {
        if (cb) cb(false);
        return;
    }
    auto& config = _configuration_manager.get_last_node_configuration();
    const auto index = config.get_index();
    const bool committed = result == 0 && index > 0 && index <= raft_get_commit_idx() &&
                           config.get_new_nodes().empty();
    if (committed) _reported_membership_index = index;
    _events->membership_changed({
        result, _pool_id, _pg_id, committed ? config.get_nodes_id() : _nodes_stat.get_node_ids(),
        committed ? static_cast<uint64_t>(index) : 0,
        core_sharded::get_core_sharded().this_shard_id()}, std::move(cb));
}

void raft_server_t::observe_committed_membership() {
    if (!_events || !_events->recovered_membership || !raft_is_leader() ||
        _configuration_manager.get_state() != cfg_state::CFG_NONE) return;
    auto& config = _configuration_manager.get_last_node_configuration();
    const auto index = config.get_index();
    if (index <= _reported_membership_index || index > raft_get_commit_idx() ||
        !config.get_new_nodes().empty()) return;
    _reported_membership_index = index;
    _events->recovered_membership({0, _pool_id, _pg_id, config.get_nodes_id(),
        static_cast<uint64_t>(index), core_sharded::get_core_sharded().this_shard_id()});
}

int raft_server_t::raft_count_votes()
{
    switch (_core.count_campaign_votes()) {
    case raft::vote_action::wait:
        break;
    case raft::vote_action::start_formal_election:
        return raft_become_prevoted_candidate();
    case raft::vote_action::become_leader:
        raft_become_leader();
        break;
    }
    return 0;
}

int raft_server_t::raft_become_candidate()
{
    SPDK_INFOLOG(pg_group, "becoming candidate pool.pg %lu.%lu term: %ld\n", _pool_id, _pg_id, raft_get_current_term());

    if (_core.begin_prevote(_node_id))
        observability::observe_raft_leader_change(RAFT_STATE_CANDIDATE);
    raft_randomize_election_timeout();
    auto election_timer = utils::get_time();
    raft_set_election_timer(election_timer);

    auto send_vote = [this](std::shared_ptr<raft_node> node){
        if (!raft_is_self(node))
        {
            SPDK_INFOLOG(pg_group, "send vote request to %d for pg %lu.%lu\n", node->raft_node_get_id(), _pool_id, _pg_id);
            raft_send_requestvote(node);
        }
    };
    _nodes_stat.for_all_node(std::move(send_vote));

    /* We've already got at least one prevote from ourself, which is enough if
     * we are the only voting node. */
    return raft_count_votes();
}

int raft_server_t::raft_become_prevoted_candidate()
{
    SPDK_INFOLOG(pg_group, "becoming prevoted candidate\n");

    const bool already_candidate = raft_is_candidate();
    const auto pending = _core.begin_election(_node_id);
    if (!already_candidate)
        observability::observe_raft_leader_change(RAFT_STATE_CANDIDATE);
    save_current_term(pending.term);
    save_vote_for(pending.vote);
    const auto generation = _core.campaign_generation();
    wait_for_hard_state([this, pending, generation](int rc) {
        if (raft_get_op_state() == raft_op_state::RAFT_DOWN ||
            raft_get_op_state() == raft_op_state::RAFT_DELETE)
            return;
        switch (_core.election_persisted(pending, generation, rc == 0)) {
        case raft::election_action::ignore:
            return;
        case raft::election_action::step_down:
            raft_become_follower();
            return;
        case raft::election_action::request_votes:
            break;
        }
        _nodes_stat.for_all_node([this](const auto& node) {
            if (!raft_is_self(node))
                raft_send_requestvote(node);
        });
        raft_count_votes();
    });
    return 0;
}

void raft_server_t::raft_become_follower(int proposal_error, raft_node_id_t leader)
{
    const bool was_leader = raft_is_leader();
    SPDK_INFOLOG(pg_group, "becoming follower, term: %ld\n", raft_get_current_term());
    if (_core.follow(leader))
        observability::observe_raft_leader_change(RAFT_STATE_FOLLOWER);
    raft_randomize_election_timeout();
    auto election_timer = utils::get_time();
    raft_set_election_timer(election_timer);
    if (was_leader) {
        if (_events && _events->leadership_lost) _events->leadership_lost(_pool_id, _pg_id);
        const int result = proposal_error ? proposal_error : err::PG_NOT_LEADER;
        stop_flush(result);
        _configuration_manager.cancel_change(result);
    }
}

int raft_server_t::_has_lease(std::shared_ptr<raft_node> node, raft_time_t now, int with_grace)
{
    if (raft_is_self(node))
        return 1;

    return raft::core::lease_valid(now, node->raft_node_get_lease(),
                                   node->raft_node_get_effective_time(),
                                   raft_get_election_timeout(),
                                   raft_get_lease_maintenance_grace(), with_grace);
}

bool raft_server_t::_has_majority_leases(raft_time_t now, int with_grace)
{
    assert(raft_get_identity() == RAFT_STATE_LEADER);

    return _core.has_voter_quorum([this, now, with_grace](raft_node_id_t voter) {
        auto node = raft_get_node(voter);
        return node && _has_lease(node, now, with_grace);
    });
}

bool raft_server_t::raft_has_majority_leases()
{
    if (_log->append_error() || !raft_get_my_node() || !_core.can_serve_lease_read())
        return false;

    /* Check without grace, because the caller may be checking leadership for
     * linearizability (§6.4). */
    return _has_majority_leases(utils::get_time(), 0 /* with_grace */);
}

void raft_server_t::task_loop(){
    while(!_tasks.empty()){
        auto task = _tasks.front();
        _tasks.pop();
        switch (task.type){
        case  task_type::SNAP_CHECK_TASK:
            handle_snap_check_task(task);
            break;
        default:
            break;
        }
    }
}

int raft_server_t::raft_periodic()
{
    refresh_observability();
    if (_op_state != raft_op_state::RAFT_ACTIVE) {
        return 0;
    }
    const auto now = utils::get_time();
    const bool can_campaign = !_core.snapshot_recovery_required() && !_log->append_error() &&
                              !_core.log().busy() && !_append_entries_buffer.in_progress() &&
                              !_core.snapshot_creating() &&
                              !_snapshot_installing && raft_get_my_node();
    const bool has_lease_quorum = !raft_is_leader() ||
                                  (!_log->append_error() && _has_majority_leases(now, 1));
    switch (_core.tick(now - raft_get_election_timer(), raft_get_election_timeout_rand(),
                       can_campaign, has_lease_quorum)) {
    case raft::tick_action::none:
        break;
    case raft::tick_action::step_down:
        SPDK_WARNLOG("pg: %lu.%lu unable to maintain majority leases: term=%ld now_ms=%ld append_error=%d\n",
                     _pool_id, _pg_id, raft_get_current_term(), now, _log->append_error());
        _nodes_stat.for_all_node([this, now](const std::shared_ptr<raft_node>& peer) {
            const auto peer_id = peer->raft_node_get_id();
            if (raft_is_self(peer) || !_core.is_voter(peer_id))
                return;
            SPDK_WARNLOG("pg: %lu.%lu voter=%d lease_ms=%ld effective_ms=%ld last_append_ms=%ld "
                         "lease_valid=%d grace_valid=%d heartbeat_suppressed=%d recovering=%d matched=%ld next=%ld\n",
                         _pool_id, _pg_id, peer_id, peer->raft_node_get_lease(),
                         peer->raft_node_get_effective_time(), peer->raft_get_append_time(),
                         _has_lease(peer, now, 0), _has_lease(peer, now, 1),
                         peer->raft_get_suppress_heartbeats(), peer->raft_node_is_recovering(),
                         peer->raft_node_get_match_idx(), peer->raft_node_get_next_idx());
        });
        raft_become_follower();
        break;
    case raft::tick_action::start_prevote:
        if (const int rc = raft_election_start(); rc)
            return rc;
        break;
    }

    task_loop();
    refresh_observability();
    return 0;
}

bool raft_server_t::raft_get_entry_term(raft_index_t idx, raft_term_t& term)
{
    if (const auto installed = _core.snapshot_term_at(idx)) {
        term = *installed;
        return true;
    }
    raft_term_t _term;
    auto entry = raft_get_log()->log_get_at_idx(idx);
    if(entry){
        term = entry->term;
        return true;
    }

    auto got = raft_get_log()->disk_get_term(idx, _term);
    if (got){
        term = _term;
    }else{
        return false;
    }
    return true;
}

int raft_server_t::raft_process_appendentries_reply(
                                     msg_appendentries_response_t* r, bool is_heartbeat)
{
    SPDK_DEBUGLOG(pg_group,
          "in pg %lu.%lu from %d, received appendentries response %s res: %d current_idx:%ld rsp current_idx:%ld rsp first_idx:%ld\
           rsp lease=%ld  current_term:%ld rsp term:%ld\n",
          _pool_id, _pg_id, r->node_id(),
          r->success() == 1 ? "SUCCESS" : "fail",
          r->success(),
          raft_get_current_idx(),
          r->current_idx(),
          r->first_idx(),
          r->lease(),
          raft_get_current_term(),
          r->term());

    auto node = raft_get_cfg_node(r->node_id());
    if (!node){
        SPDK_INFOLOG(pg_group, "not find node %d in cfg nodes\n", r->node_id());
        return 1;
    }

    auto process_response = [this, node](int result, raft_index_t end_idx){
        if (result != 0) {
            node->raft_node_set_recovering(false);
            learner_result(result, node);
            return;
        }

        if (result == 0 && end_idx > _core.commit_index())
            raft_node_process_commit(end_idx);
    };

    node->raft_set_suppress_heartbeats(false);
    if (!raft_is_leader()){
        SPDK_ERRLOG("node %d is not leader\n", raft_get_nodeid());
        process_response(err::PG_NOT_LEADER, node->raft_get_end_idx());
        return err::PG_NOT_LEADER;
    }

    const int status = r->success();
    const bool replica_error = status == err::PG_NOT_FOUND || status == -ENOSPC ||
                               status == raft_error::SHUTDOWN || status == err::PG_SHUTDOWN ||
                               status == err::PG_INITIALIZING || status == err::PG_DELETED;
    switch (_core.check_append_reply(r->term(), replica_error)) {
    case raft::append_reply_action::ignore:
        return 1;
    case raft::append_reply_action::advance_term:
        observe_higher_term(r->term());
        raft_become_follower();
        SPDK_ERRLOG("node %d stepped down: peer %d reported term %ld\n",
                    raft_get_nodeid(), node->raft_node_get_id(), r->term());
        process_response(err::PG_NOT_LEADER, node->raft_get_end_idx());
        return err::PG_NOT_LEADER;
    case raft::append_reply_action::accept:
        break;
    }

    const bool waiting_for_learner = status == err::PG_NOT_FOUND ||
                                     status == err::PG_INITIALIZING || status == -EAGAIN;
    if (waiting_for_learner && _configuration_manager.is_pending_learner(node))
        return 0;

    if (replica_error) {
        SPDK_WARNLOG("append to pg %lu.%lu at node %d failed: %s\n",
                     _pool_id, _pg_id, r->node_id(), err::string_status(status));
        process_response(status, node->raft_get_end_idx());
        return status;
    }

    using raft::replication_reply;
    replication_reply reply;
    if (status != raft_error::NEEDS_SNAPSHOT && _core.sending_snapshot_to(node->raft_node_get_id()))
        return 0;
    switch (status) {
    case raft_error::NEEDS_SNAPSHOT:
        reply = replication_reply::needs_snapshot;
        break;
    case -EINVAL:
        reply = replication_reply::invalid_probe;
        break;
    case raft_error::LOG_NOT_MATCH:
        reply = replication_reply::conflict;
        break;
    case 0:
    case 1:
        node->raft_node_set_lease(r->lease());
        reply = status == 1 ? replication_reply::accepted : replication_reply::rejected;
        break;
    default:
        process_response(status, node->raft_get_end_idx());
        return status;
    }

    switch (_core.advance_replication(node->raft_node_get_id(), node->progress(), reply,
                                      r->first_idx(), r->current_idx(),
                                      node->raft_node_is_recovering(), is_heartbeat)) {
    case raft::replication_action::ignore:
        return reply == replication_reply::invalid_probe ? 1 : 0;
    case raft::replication_action::retry:
        if (reply == replication_reply::accepted)
            SPDK_INFOLOG(pg_group, "recovery idx [%ld - %ld] to node %d success. current idx %ld\n",
                        r->first_idx(), r->current_idx(), node->raft_node_get_id(), raft_get_current_idx());
        dispatch_recovery(node);
        return reply == replication_reply::accepted ? 0 : 1;
    case raft::replication_action::send_snapshot:
        node->raft_node_set_recovering(true);
        return _recovery_by_snapshot(node);
    case raft::replication_action::check_commit:
        process_response(0, r->current_idx());
        return 0;
    case raft::replication_action::report_failure:
        process_response(err::PG_OPERATION_FAILED, node->raft_get_end_idx());
        return 1;
    case raft::replication_action::invalid:
        return -EINVAL;
    }
    return 0;
}

bool raft_server_t::advance_follower_append(raft::follower_append append)
{
    if (_op_state == raft_op_state::RAFT_DOWN || _op_state == raft_op_state::RAFT_DELETE)
        return false;
    const auto result = _core.advance_follower_append(append);
    if (result == raft::follower_append_result::committed)
        observe_commit_advance(_core.commit_index());
    return result != raft::follower_append_result::stale_or_unstable;
}

struct follow_disk_append_complete : public utils::context{
    follow_disk_append_complete(raft_index_t _start_idx, raft_index_t _end_idx,
    raft_index_t _commit_idx, raft_server_t* _raft, raft_node_id_t _leader, msg_appendentries_response_t *_rsp,
    utils::context* _complete,
    std::chrono::steady_clock::time_point _started_at,
    std::chrono::steady_clock::time_point _log_io_started_at)
    : start_idx(_start_idx)
    , end_idx(_end_idx)
    , commit_idx(_commit_idx)
    , raft(_raft)
    , term(_raft->raft_get_current_term())
    , leader(_leader)
    , rsp(_rsp)
    , complete(_complete)
    , started_at(_started_at)
    , log_io_started_at(_log_io_started_at) {}

    void finish(int r) override {
        if (!r && !raft->advance_follower_append({term, leader, end_idx, commit_idx})) {
            r = -EAGAIN;
            rsp->set_term(raft->raft_get_current_term());
        }
        SPDK_DEBUGLOG(pg_group, "follow_disk_append_complete finish, in pg %lu.%lu, start_idx: %ld end_idx: %ld commit_idx %ld result: %d.\n",
                raft->raft_get_pool_id(), raft->raft_get_pg_id(), start_idx, end_idx, commit_idx, r);
        if(r != 0){
            SPDK_ERRLOG("follow_disk_append_complete, result: %d\n", r);
            rsp->set_success(r);
        }
        observability::observe_stage(
          "raft", "appendentries_follower_append",
          std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - started_at).count(),
          r);
        observability::observe_stage(
          "raft", "appendentries_follower_log_io",
          std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - log_io_started_at).count(),
          r);
        complete->complete(r);
    }
    raft_index_t start_idx;
    raft_index_t end_idx;
    raft_index_t commit_idx;
    raft_server_t* raft;
    raft_term_t term;
    raft_node_id_t leader;
    msg_appendentries_response_t *rsp;
    utils::context* complete;
    std::chrono::steady_clock::time_point started_at;
    std::chrono::steady_clock::time_point log_io_started_at;
};

int raft_server_t::raft_recv_appendentries(
    raft_node_id_t node_id,
    const msg_appendentries_t* ae,
    msg_appendentries_response_t *r,
    utils::context* complete
    )
{
    raft_time_t election_timer1;
    int entries_num = ae->entries_size();

    if (0 < entries_num)
        SPDK_DEBUGLOG(pg_group, "recvd appendentries from node %d pg: %lu.%lu current_term: %ld request_term:%ld current_idx:%ld \
              request leader_commit:%ld request prev_log_idx:%ld request prev_log_term:%ld entry_num:%d\n",
              ae->node_id(),
              ae->pool_id(), ae->pg_id(),
              raft_get_current_term(),
              ae->term(),
              raft_get_current_idx(),
              ae->leader_commit(),
              ae->prev_log_idx(),
              ae->prev_log_term(),
              entries_num);

    auto hand_error = [this, r, ae, complete](int err_num){
        r->set_term(raft_get_current_term());
        if (1 != r->success())
            r->set_current_idx(raft_get_current_idx());
        const auto previous = ae->prev_log_idx();
        r->set_first_idx(previous == std::numeric_limits<raft_index_t>::max() ? previous : previous + 1);
        complete->complete(err_num);
        return err_num;
    };

    r->set_node_id(raft_get_nodeid());
    r->set_success(0);
    if (const auto rc = _log->append_error(); rc) {
        r->set_success(rc);
        return hand_error(rc);
    }

    switch (_core.check_append_term(ae->term())) {
    case raft::append_term_action::reject:
        return hand_error(-EINVAL);
    case raft::append_term_action::advance_term:
        observe_higher_term(ae->term());
        [[fallthrough]];
    case raft::append_term_action::follow:
        raft_become_follower(0, node_id);
        break;
    case raft::append_term_action::accept:
        _core.follow(node_id);
        break;
    }

    election_timer1 = utils::get_time();
    raft_set_election_timer(election_timer1);
    if (!_core.term_is_durable() || _core.log().busy()) {
        persist_observed_term();
        r->set_success(-EAGAIN);
        return hand_error(-EAGAIN);
    }
    if (_core.snapshot_recovery_required()) {
        r->set_success(raft_error::NEEDS_SNAPSHOT);
        return hand_error(raft_error::NEEDS_SNAPSHOT);
    }
    r->set_lease(election_timer1 + _election_timeout);

    using action = raft::follower_append_action;
    const auto plan = _core.plan_follower_append(
      ae->prev_log_idx(), ae->prev_log_term(), _log->log_get_base_index(), entries_num,
      [this](raft_index_t index) -> std::optional<raft_term_t> {
        raft_term_t term = 0;
        if (raft_get_entry_term(index, term)) return term;
        return std::nullopt;
      },
      [ae](int offset) { return ae->entries(offset).term(); });
    switch (plan.action) {
    case action::retry:
        r->set_success(-EAGAIN);
        return hand_error(-EAGAIN);
    case action::missing_prefix:
        SPDK_WARNLOG("pg %lu.%lu AE from %d no log at prev_idx %ld, current idx %ld\n",
                     _pool_id, _pg_id, ae->node_id(), ae->prev_log_idx(), raft_get_current_idx());
        return hand_error(-EINVAL);
    case action::missing_retained:
        r->set_success(-EIO);
        return hand_error(-EIO);
    case action::committed_conflict:
        SPDK_ERRLOG("pg %lu.%lu AE conflicts with committed entry %ld\n",
                    _pool_id, _pg_id, plan.conflict_index);
        r->set_success(raft_error::SHUTDOWN);
        return hand_error(raft_error::SHUTDOWN);
    case action::truncate_and_reject:
        raft_log_truncate(
          plan.conflict_index,
          [r, hand_error = std::move(hand_error)](void*, int result) {
            const int error = result ? result : raft_error::LOG_NOT_MATCH;
            r->set_success(error);
            hand_error(error);
          }, nullptr);
        return raft_error::LOG_NOT_MATCH;
    case action::truncate_and_append:
    case action::append:
        break;
    }

    r->set_success(1);
    r->set_current_idx(ae->prev_log_idx() + plan.append_offset);

    auto append_entry_func = [this, node_id, entries_num, ae, complete, r, hand_error](int i){
        const auto append_started_at = std::chrono::steady_clock::now();
        /* 4. Append any new entries not already in the log */
        int k = entries_num - i;
        const raft_index_t start_idx = ae->prev_log_idx() + 1 + i;
        const raft_index_t end_idx = start_idx + k - 1;
        std::vector<std::shared_ptr<raft::entry>> entries;
        entries.reserve(k);
        for(auto j = i; j < entries_num; j++){
            const auto& wire = ae->entries(j);
            auto entry = std::make_shared<raft::entry>(wire.term(), start_idx + j - i, wire.type(),
                                                       wire.meta(), wire.data());
            _log->cache_entry(entry, nullptr);
            entries.emplace_back(std::move(entry));
        }
        SPDK_DEBUGLOG(pg_group, "in pg %lu.%lu, start_idx: %ld  end_idx: %ld \n", _pool_id, _pg_id, start_idx, end_idx);
        for (const auto& entry : entries)
            check_and_set_configuration(entry);
        i += k;
        r->set_current_idx(ae->prev_log_idx() + i);

        r->set_term(raft_get_current_term());
        r->set_first_idx(ae->prev_log_idx() + 1);
        if(start_idx > end_idx){
            if (!advance_follower_append({ae->term(), node_id, r->current_idx(), ae->leader_commit()})) {
                r->set_success(-EAGAIN);
                hand_error(-EAGAIN);
                return;
            }

            //空的append entry request
            observability::observe_stage(
              "raft", "appendentries_follower_append",
              std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - append_started_at).count(),
              0);
            complete->complete(0);
            return;
        }
        _core.cache_log_tail(end_idx);
        const auto log_io_started_at = std::chrono::steady_clock::now();
        observability::observe_stage(
          "raft", "appendentries_follower_prepare",
          std::chrono::duration_cast<std::chrono::microseconds>(
            log_io_started_at - append_started_at).count(),
          0);
        auto append_complete = new follow_disk_append_complete(
          start_idx, end_idx, ae->leader_commit(), this, node_id, r, complete, append_started_at,
          log_io_started_at);
        raft_disk_append_entries(start_idx, end_idx, append_complete);
    };


    if (plan.action == action::truncate_and_append) {
        raft_log_truncate(
          plan.conflict_index,
          [this, append_entry_func, offset = plan.append_offset, r, hand_error,
           term = ae->term(), node_id](void*, int result) {
            if (result) {
                r->set_success(result);
                hand_error(result);
                return;
            }
            if (!owns_follower_completion(term, node_id)) {
                r->set_success(-EAGAIN);
                hand_error(-EAGAIN);
                return;
            }
            append_entry_func(offset);
          }, nullptr);
        return 0;
    }

    append_entry_func(plan.append_offset);
    return 0;
}

void raft_server_t::receive_vote(const msg_requestvote_t* request,
                                 msg_requestvote_response_t* response,
                                 std::function<void()> done)
{
    if (_log->append_error() || _snapshot_installing || _core.snapshot_recovery_required() ||
        _configuration_manager.get_last_node_configuration().get_index() > stable_log_index() ||
        raft_get_op_state() == raft_op_state::RAFT_DOWN ||
        raft_get_op_state() == raft_op_state::RAFT_DELETE) {
        response->set_node_id(raft_get_nodeid());
        response->set_term(raft_get_current_term());
        response->set_prevote(request->prevote());
        response->set_vote_granted(0);
        done();
        return;
    }

    raft_recv_requestvote(request->node_id(), request, response);
    if (request->prevote() || response->vote_granted() != 1) {
        done();
        return;
    }
    const auto pending = _core.current_hard_state();
    wait_for_hard_state([this, pending, response, done = std::move(done)](int rc) {
        const bool durable = _core.advance_hard_state(pending, rc == 0);
        if (!durable || _log->append_error() || _snapshot_installing || _core.snapshot_recovery_required() ||
            raft_get_op_state() == raft_op_state::RAFT_DOWN ||
            raft_get_op_state() == raft_op_state::RAFT_DELETE) {
            response->set_vote_granted(0);
            response->set_term(raft_get_current_term());
        }
        done();
    });
}

int raft_server_t::raft_recv_requestvote(raft_node_id_t node_id,
                          const msg_requestvote_t* vr,
                          msg_requestvote_response_t *r)
{
    raft_time_t now = utils::get_time();
    SPDK_INFOLOG(pg_group, "raft_recv_requestvote from node %d pg %lu.%lu term %ld current_term %ld candidate_id %d \
            last_log_idx %ld last_log_term %ld prevote %d\n",
            node_id, vr->pool_id(), vr->pg_id(),
            vr->term(), raft_get_current_term(), vr->candidate_id(),
            vr->last_log_idx(), vr->last_log_term(), vr->prevote());
    auto node = raft_get_node(node_id);
    if (!node)
        node = _nodes_stat.get_new_node(node_id);
    r->set_node_id(raft_get_nodeid());
    r->set_prevote(vr->prevote());
    if (node_id != vr->candidate_id() || !_core.is_voter(node_id) ||
        !_core.is_voter(raft_get_nodeid())) {
        r->set_term(raft_get_current_term());
        r->set_vote_granted(RAFT_REQUESTVOTE_ERR_UNKNOWN_NODE);
        return 0;
    }

    if (_core.should_advance_vote_term(vr->term(), vr->prevote()))
    {
        SPDK_INFOLOG(pg_group, "current_term %ld  request term %ld\n", raft_get_current_term(), vr->term());
        observe_higher_term(vr->term());
        raft_become_follower();
    }

    if (_core.vote_protected(vr->candidate_id(), now - raft_get_election_timer(),
                             now - raft_get_start_time(), raft_get_election_timeout(),
                             raft_get_first_start()) ||
        _core.log().busy() || _append_entries_buffer.in_progress())
    {
        r->set_vote_granted(0);
        goto done;
    }

    {
        const auto local_index = raft_get_current_idx();
        raft_term_t term = 0;
        const bool known = local_index == 0 || raft_get_entry_term(local_index, term);
        const bool grant = _core.grant_vote(vr->candidate_id(),
          {vr->term(), vr->last_log_idx(), vr->last_log_term(), vr->prevote() != 0},
          local_index, known ? std::optional<raft_term_t>{term} : std::nullopt);
        if (!grant) {
            r->set_vote_granted(0);
            goto done;
        }
        SPDK_INFOLOG(pg_group, "should_grant_vote\n");
        /* It shouldn't be possible for a leader or prevoted candidate to grant a vote
         * Both states would have voted for themselves
         * A candidate may grant a prevote though */
        assert(!raft_is_leader() && (!raft_is_candidate() || raft_get_prevote() || vr->prevote()));

        r->set_vote_granted(1);
        if (!vr->prevote())
        {
            save_vote_for(_core.vote());
            raft_set_election_timer(now);
        }
    }

done:
    SPDK_INFOLOG(pg_group, "node requested vote%s: %d replying: %s \n",
          vr->prevote() ? " (prevote)" : "",
          node == nullptr ? -1 : node->raft_node_get_id(),
          r->vote_granted() == 1 ? "granted" :
          r->vote_granted() == 0 ? "not granted" : "unknown");

    // A granted PreVote acknowledges the probe's term without advancing
    // local HardState. Rejections still report the receiver's actual term.
    r->set_term(vr->prevote() && r->vote_granted() == 1 ?
                vr->term() : raft_get_current_term());
    r->set_prevote(vr->prevote());
    return 0;
}

int raft_server_t::raft_process_requestvote_reply(
                                   msg_requestvote_response_t* r)
{
    SPDK_INFOLOG(pg_group, "node responded to requestvote%s for pg %lu.%lu from node %d status:%s current_term:%ld rsp term:%ld \n",
          r->prevote() ? " (prevote)" : "",
          raft_get_pool_id(), raft_get_pg_id(),
          r->node_id(),
          r->vote_granted() == 1 ? "granted" :
          r->vote_granted() == 0 ? "not granted" : "unknown",
          raft_get_current_term(),
          r->term());
    switch (_core.receive_vote_reply(r->term(), r->prevote(),
                                    r->vote_granted() == RAFT_REQUESTVOTE_ERR_GRANTED)) {
    case raft::vote_reply_action::ignore:
        return 0;
    case raft::vote_reply_action::advance_term:
        observe_higher_term(r->term());
        raft_become_follower();
        return 0;
    case raft::vote_reply_action::count:
        if (_core.record_campaign_vote(r->node_id()))
            return raft_count_votes();
        return 0;
    }
    return 0;
}

void raft_server_t::raft_write_entry_finish(raft_index_t start_idx, raft_index_t end_idx, int result){
    SPDK_DEBUGLOG(pg_group, "raft_write_entry_finish, pg %lu.%lu [%ld-%ld] commit: %ld result: %d\n",
                   raft_get_pool_id(), raft_get_pg_id(),
                   start_idx, end_idx, raft_get_commit_idx(), result);
    raft_get_log()->raft_write_entry_finish(start_idx, end_idx, result);
    // raft_flush();
}

void raft_server_t::raft_node_process_commit(raft_index_t index){
    if (!raft_is_leader())
        return;

    raft_term_t term = 0;
    if (!raft_get_entry_term(index, term) || term != _core.term())
        return;

    const auto matched = [this](raft_node_id_t voter) -> raft_index_t {
        if (voter == raft_get_nodeid()) return stable_log_index();
        auto node = raft_get_node(voter);
        return node ? node->raft_node_get_match_idx() : 0;
    };
    if (!_core.commit_configured(index, term, matched))
        return;
    observe_commit_advance(index);
    if (_commit_latency_active) {
        observability::observe_raft_stage(
            "raft", "raft_commit",
            std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - _commit_latency_started_at).count(), 0);
        _commit_latency_active = false;
    }
    raft_flush_if_ready();
}

void raft_server_t::raft_flush_if_ready(){
    if (!raft_is_leader() || raft_get_op_state() != raft_op_state::RAFT_ACTIVE)
        return;
    advance_membership_change();
    observe_committed_membership();
    if (!_flush_pending || !_core.can_flush_proposals()) {
        return;
    }
    raft_observe_flush_gate_wait();
    raft_flush();
}

void raft_server_t::raft_disk_append_finish(raft_index_t start_idx, raft_index_t end_idx, int result){
    if (result) {
        raft_become_follower(result);
        // The failed batch never acquired local durability. Fail its callers
        // and drain queued proposals without discarding earlier applied entries.
        const auto first_uncommitted = std::max(start_idx, raft_get_commit_idx() + 1);
        if (first_uncommitted <= end_idx)
            _log->raft_write_entry_finish(first_uncommitted, end_idx, result);
        return;
    }
    raft_node_process_commit(end_idx);
}

struct disk_append_complete : public utils::context{
    disk_append_complete(raft_index_t _start_idx, raft_index_t _end_idx, raft_server_t* _raft)
    : start_idx(_start_idx)
    , end_idx(_end_idx)
    , raft(_raft)
    , term(_raft->raft_get_current_term())
    , started_at(std::chrono::steady_clock::now()) {}

    void finish(int r) override {
        SPDK_DEBUGLOG(pg_group, "disk_append_complete, in pg %lu.%lu, start_idx: %ld end_idx: %ld result: %d\n",
                       raft->raft_get_pool_id(), raft->raft_get_pg_id(), start_idx, end_idx, r);
        if(r != 0)
            SPDK_ERRLOG("disk_append_complete, result: %d\n", r);
        observability::observe_stage(
          "raft", "log_append", std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - started_at).count(), r);
        if (raft->owns_leader_completion(term))
            raft->raft_disk_append_finish(start_idx, end_idx, r);
    }
    raft_index_t start_idx;
    raft_index_t end_idx;
    raft_server_t* raft;
    raft_term_t term;
    std::chrono::steady_clock::time_point started_at;
};

int raft_server_t::raft_write_entry(std::shared_ptr<raft::entry> ety,
                    utils::context *complete)
{
    auto handle_error = [this, complete](int rerrno){
        if(rerrno != 0){
            SPDK_WARNLOG("handle raft entry in pg %lu.%lu failed: %s\n", raft_get_pool_id(), raft_get_pg_id(),
                err::string_status(rerrno));
            if(complete)
                complete->complete(rerrno);
        }
        return rerrno;
    };

    if (const auto rc = _log->append_error(); rc)
        return handle_error(rc);

    if (raft_get_op_state() == raft_op_state::RAFT_DOWN)
        return handle_error(err::PG_SHUTDOWN);
    if (raft_get_op_state() == raft_op_state::RAFT_DELETE)
        return handle_error(err::PG_DELETED);

    const auto proposal = _core.propose(raft_entry_is_cfg_change(ety));
    switch (proposal.status) {
    case raft::proposal_status::not_leader:
        return handle_error(err::PG_NOT_LEADER);
    case raft::proposal_status::snapshot_in_progress:
        return handle_error(raft_error::SNAPSHOT_IN_PROGRESS);
    case raft::proposal_status::accept:
        break;
    }

    ety->term = proposal.term;
    if (!_commit_latency_active) {
        _commit_latency_started_at = std::chrono::steady_clock::now();
        _commit_latency_active = true;
    }
    _proposals.emplace_back(std::move(ety), complete);

    raft_mark_flush_pending();
    SPDK_DEBUGLOG(pg_group, "append entry to queue, current index %ld, commit index %ld\n",
                  raft_get_current_idx(), raft_get_commit_idx());
    return 0;
}

bool raft_server_t::cache_proposals()
{
    if (_proposals.empty())
        return false;

    auto next = raft_get_current_idx() + 1;
    if (raft_entry_is_cfg_change(_proposals.front().first)) {
        auto [entry, complete] = std::move(_proposals.front());
        _proposals.pop_front();
        entry->index = next;
        if (entry->type == RAFT_LOGTYPE_ADD_NONVOTING_NODE) {
            if (complete || !get_cfg_entry_complete().first)
                set_cfg_entry_complete(std::move(entry), complete);
        } else {
            ++next;
            if (complete)
                set_cfg_complete(complete);
            reset_cfg_entry();
            _log->cache_entry(std::move(entry), nullptr);
        }
    }

    while (!_proposals.empty() && !raft_entry_is_cfg_change(_proposals.front().first)) {
        auto [entry, complete] = std::move(_proposals.front());
        _proposals.pop_front();
        entry->index = next++;
        _log->cache_entry(std::move(entry), complete);
    }
    return true;
}

void raft_server_t::cancel_proposals(int status)
{
    while (!_proposals.empty()) {
        auto* complete = _proposals.front().second;
        _proposals.pop_front();
        if (complete)
            complete->complete(status);
    }
}

void raft_server_t::stop_flush(int state){
    _flush_pending = false;
    _commit_latency_active = false;
    auto last_cache_idx = raft_get_last_cache_entry();
    const auto current = raft_get_current_idx();
    SPDK_INFOLOG(pg_group, "delete entrys [%lu, %lu]\n", current + 1, last_cache_idx);
    if(last_cache_idx <= current){
        cancel_proposals(state);
        return;
    }

    raft_get_log()->raft_write_entry_finish(current + 1, last_cache_idx, state);
    raft_get_log()->remove_entry_between(current + 1, last_cache_idx);

    cancel_proposals(state);
}

void raft_server_t::stop_processing_entrys(int state){
    _commit_latency_active = false;
    const auto current = raft_get_current_idx();
    SPDK_INFOLOG(pg_group, "stop entrys [%lu, %lu]\n", _first_idx, current);

    raft_get_log()->raft_write_entry_finish(_first_idx, current, state);
    raft_get_log()->remove_entry_between(_first_idx, current);
}

void raft_server_t::_static_merger_info(int64_t merger_num, raft_index_t current_idx){
    _disk_io_num++;
    if(merger_num >= 100)
        _merger_hundred_num++;
    if(merger_num >= 50)
        _merger_fifty_num++;
    else if(merger_num >= 20)
        _merger_twenty_num++;
    else if(merger_num >= 10)
        _merger_ten_num++;
    else if(merger_num >= 5)
        _merger_five_num++;
    else if(merger_num >= 2)
        _merger_tow_num++;
    if(current_idx % 10000 == 0){
        SPDK_INFOLOG(pg_group, "pg %lu.%lu, io num: %ld, disk io num: %ld, merger 2: %ld, merger 5: %ld, merger 10: %ld, merfer 20: %ld, merger 50: %ld, merger 100: %ld\n",
                raft_get_pool_id(), raft_get_pg_id(), current_idx, _disk_io_num, _merger_tow_num, _merger_five_num,
                _merger_ten_num, _merger_twenty_num, _merger_fifty_num, _merger_hundred_num);
    }
}

bool raft_server_t::poll_ready(bool flush_proposals) {
    if (_op_state == raft_op_state::RAFT_DOWN || _op_state == raft_op_state::RAFT_DELETE) return false;
    bool processed = _append_entries_buffer.do_flush();
    const bool flush_leader = flush_proposals && _op_state == raft_op_state::RAFT_ACTIVE && raft_is_leader();
    if (flush_leader && _flush_pending && !_core.can_flush_proposals()) {
        //上一批还没处理完
        // Keep this as a sampled stage rather than a log line. It tells the
        // performance harness whether the single-uncommitted-batch gate is
        // actually limiting throughput without adding unbounded log output.
        raft_mark_flush_gate_blocked();
        observability::observe_stage("raft", "flush_gate_blocked", 0, 0);
    }
    if (flush_leader) {
        processed |= _flush_pending && _core.can_flush_proposals();
        raft_flush_if_ready();
    }
    if (_op_state == raft_op_state::RAFT_ACTIVE && raft_apply_entry() == SPDK_POLLER_BUSY) processed = true;
    return processed;
}

void raft_server_t::raft_flush(){
    // Clear the gate before inspecting the queue. A proposal that arrives
    // after this point sets it again for the next poller turn.
    raft_observe_flush_pending_wait();
    _flush_pending = false;
    if(!raft_is_leader()){
        SPDK_ERRLOG("not leader\n");
        stop_flush(err::PG_NOT_LEADER);
        return;
    }
    if(raft_get_op_state() == raft_op_state::RAFT_DOWN){
        SPDK_INFOLOG(pg_group, "pg %lu.%lu: %s\n", raft_get_pool_id(), raft_get_pg_id(),
                err::string_status(err::PG_SHUTDOWN));
        stop_flush(err::PG_SHUTDOWN);
        return;
    }else if(raft_get_op_state() == raft_op_state::RAFT_DELETE){
        SPDK_INFOLOG(pg_group, "pg %lu.%lu: %s\n", raft_get_pool_id(), raft_get_pg_id(),
                err::string_status(err::PG_DELETED));
        stop_flush(err::PG_DELETED);
        return;
    }

    const auto cached = raft_get_last_cache_entry();
    std::shared_ptr<raft::entry> entry;
    const auto plan = _core.plan_leader_batch(cached, [this, &entry](raft_index_t index) -> std::optional<bool> {
        entry = _log->get_entry(index);
        if (!entry) return std::nullopt;
        return raft_entry_is_cfg_change(entry);
    });
    switch (plan.action) {
    case raft::leader_batch_action::pull_proposals:
        if(!cache_proposals()){
            return;
        }
        if(get_configuration_state() == cfg_state::CFG_CATCHING_START){
            entry = get_cfg_entry_complete().first;
            if(entry){
                //处理RAFT_LOGTYPE_ADD_NONVOTING_NODE entry
                process_conf_change_entry(entry);
                return;
            }
        }
        return raft_flush();
    case raft::leader_batch_action::reject_cache_gap:
        SPDK_ERRLOG(
          "raft log cache gap in pg %lu.%lu at index %lu (last cache index %lu, current index %lu)\n",
          raft_get_pool_id(), raft_get_pg_id(), plan.first, cached, raft_get_current_idx());
        stop_flush(raft_error::LOG_NOT_MATCH);
        return;
    case raft::leader_batch_action::membership:
        _first_idx = plan.first;
        _core.cache_log_tail(plan.last);
        process_conf_change_entry(entry);
        return;
    case raft::leader_batch_action::replicate:
        break;
    }

    _first_idx = plan.first;
    const auto last_cache_idx = plan.last;
    _core.cache_log_tail(last_cache_idx);
    observability::observe_raft_batch(
      _pool_id, _pg_id, last_cache_idx - _first_idx + 1);
    SPDK_DEBUGLOG(pg_group, "in pg %lu.%lu first_idx: %lu current_idx: %lu _commit_idx: %lu\n",
            raft_get_pool_id(), raft_get_pg_id(), _first_idx, last_cache_idx, raft_get_commit_idx());

    _static_merger_info(last_cache_idx - _first_idx + 1, last_cache_idx);
    auto send_data = [this, last_cache_idx](std::shared_ptr<raft_node> node){
        if (!node || raft_is_self(node))
            return;

        /* send new entried to peers who are not recovering */
        raft_index_t next_idx = node->raft_node_get_next_idx();
        if(!node->raft_node_is_recovering()){
            SPDK_DEBUGLOG(pg_group, "in pg %lu.%lu, send to node %d _next_idx: %ld  _first_idx: %lu _current_idx: %ld\n",
                    _pool_id, _pg_id, node->raft_node_get_id(), next_idx, _first_idx, last_cache_idx);
            node->raft_set_end_idx(last_cache_idx);
            raft_send_appendentries(node, _first_idx, last_cache_idx);
        }
        else{
            SPDK_DEBUGLOG(pg_group, "in pg %lu.%lu, node %d is recovering,  next_idx: %ld first_idx: %ld \n",
                    _pool_id, _pg_id, node->raft_node_get_id(), next_idx, _first_idx);
        }
    };
    _nodes_stat.for_all_node(std::move(send_data));

    disk_append_complete *append_complete = new disk_append_complete(_first_idx, last_cache_idx, this);
    raft_disk_append_entries(_first_idx, last_cache_idx, append_complete);
}

void raft_server_t::check_and_set_configuration(std::shared_ptr<raft::entry> entry){
    if(entry->type != RAFT_LOGTYPE_CONFIGURATION)
        return;

    SPDK_INFOLOG(pg_group, "update configuration, pg %lu.%lu entry type %d, index: %ld \n",
            raft_get_pool_id(), raft_get_pg_id(), entry->type, entry->index);
    raft_configuration config;
    config.ParseFromString(entry->metadata);

    int old_node_size = config.old_nodes_size();
    int new_node_size = config.new_nodes_size();
    std::vector<raft_node_info> new_nodes;
    std::vector<raft_node_info> old_nodes;

    for(int i = 0; i < new_node_size; i++){
        auto node_info = config.new_nodes(i);
        new_nodes.emplace_back(std::move(node_info));
    }
    for(int i = 0; i < old_node_size; i++){
        auto node_info = config.old_nodes(i);
        old_nodes.emplace_back(std::move(node_info));
    }

    if(old_node_size > 0){
        node_configuration node_config(entry->index, entry->term, std::move(new_nodes), std::move(old_nodes));
        _configuration_manager.add_node_configuration(std::move(node_config));
    }else{
        /*
          CFG_UPDATE_NEW_CFG阶段的entry里面config中old_nodes为空，既old_nodes为空
          此时应该设置node_configuration的_nodes为new_nodes，_new_nodes为空
        */
        node_configuration node_config(entry->index, entry->term, std::vector<raft_node_info>{}, std::move(new_nodes));
        _configuration_manager.add_node_configuration(std::move(node_config));
    }

    update_nodes_stat(_configuration_manager.get_last_node_configuration());
}

void raft_server_t::process_conf_change_entry(std::shared_ptr<raft::entry> entry){
    switch (entry->type){
    case RAFT_LOGTYPE_ADD_NONVOTING_NODE:
    {
        process_conf_change_add_nonvoting(entry);
        // raft_flush();
        break;
    }
    case RAFT_LOGTYPE_CONFIGURATION:
    {
        process_conf_change_configuration(entry);
        break;
    }
    default:
        break;
    }
}


void raft_server_t::finish_membership_change(int result)
{
    auto* complete = get_cfg_entry_complete().second;
    _configuration_manager.reset_change();
    if (result == 0 && !_configuration_manager.find_node(raft_get_nodeid()))
        raft_step_down(_configuration_manager.get_last_node_configuration().get_index());
    send_pg_member_change_finished_notify(result, [complete, result](bool ok) {
        if (complete)
            complete->complete(ok ? result : err::PEER_NOT_CONNECTED);
    });
}

int raft_server_t::append_configuration(const raft_configuration& config)
{
    auto entry = std::make_shared<raft::entry>();
    entry->type = RAFT_LOGTYPE_CONFIGURATION;
    config.SerializeToString(&entry->metadata);
    return raft_write_entry(std::move(entry), nullptr);
}

void raft_server_t::learner_result(int result, const std::shared_ptr<raft_node>& node)
{
    const auto id = node->raft_node_get_id();
    if (_core.membership_state() != cfg_state::CFG_CATCHING_UP ||
        _configuration_manager.get_catch_up_node(id) != node)
        return;
    const auto action = _core.learner_completed(id, result == 0);
    if (action == raft::membership_action::abort) {
        finish_membership_change(result);
    } else if (action == raft::membership_action::append_joint || action == raft::membership_action::append_final) {
        raft_configuration config;
        raft_configuration target;
        target.ParseFromString(get_cfg_entry_complete().first->metadata);
        *config.mutable_new_nodes() = target.new_nodes();
        reset_cfg_entry();
        if (action == raft::membership_action::append_joint) {
            for (const auto& peer : _configuration_manager.get_last_node_configuration().get_nodes())
                *config.add_old_nodes() = peer;
        }
        if (const int status = append_configuration(config); status != 0)
            finish_membership_change(status);
    }
}

void raft_server_t::advance_membership_change()
{
    switch (_core.membership_at_commit()) {
    case raft::membership_action::append_final: {
        raft_configuration config;
        for (const auto& peer : _configuration_manager.get_last_node_configuration().get_new_nodes())
            *config.add_new_nodes() = peer;
        if (append_configuration(config) == 0)
            _core.final_configuration_queued();
        break;
    }
    case raft::membership_action::finish:
        finish_membership_change(0);
        break;
    default:
        break;
    }
}

void raft_server_t::process_conf_change_configuration(std::shared_ptr<raft::entry> entry){
    SPDK_INFOLOG(pg_group, "in pg %lu.%lu , process entry type %d, index: %ld \n", _pool_id, _pg_id, entry->type, entry->index);
    raft_configuration config;
    config.ParseFromString(entry->metadata);

    int old_node_size = config.old_nodes_size();
    _core.configuration_appended(entry->index, old_node_size > 0);

    std::vector<raft_node_info> new_nodes;
    std::vector<raft_node_info> old_nodes;
    std::set<raft_node_id_t> nodes;

    int new_node_size = config.new_nodes_size();
    for(int i = 0; i < new_node_size; i++){
        auto node_info = config.new_nodes(i);
        nodes.insert(node_info.node_id());
        new_nodes.emplace_back(std::move(node_info));
    }

    for(int i = 0; i < old_node_size; i++){
        auto node_info = config.old_nodes(i);
        nodes.insert(node_info.node_id());
        old_nodes.emplace_back(std::move(node_info));
    }

    if(old_node_size > 0){
        node_configuration node_config(entry->index, entry->term, std::move(new_nodes), std::move(old_nodes));
        _configuration_manager.add_node_configuration(std::move(node_config));
    }else{
        /*
          CFG_UPDATE_NEW_CFG阶段的entry里面config中old_nodes为空，既old_nodes为空
          此时应该设置node_configuration的_nodes为new_nodes，_new_nodes为空
        */
        node_configuration node_config(entry->index, entry->term, std::vector<raft_node_info>{}, std::move(new_nodes));
        _configuration_manager.add_node_configuration(std::move(node_config));
    }
    update_nodes_stat(_configuration_manager.get_last_node_configuration(), _configuration_manager.catch_up_nodes());

    std::for_each(
      std::cbegin(nodes),
      std::cend(nodes),
      [this, index = entry->index](const raft_node_id_t &node_id){
        auto node = raft_get_cfg_node(node_id);
        if(!node){
            return;
        }
        if(raft_is_self(node))
            return;
        raft_index_t next_idx = node->raft_node_get_next_idx();
        if(!node->raft_node_is_recovering()){
            SPDK_INFOLOG(pg_group, "in pg %lu.%lu , send to node %d _next_idx: %ld _first_idx: %lu _current_idx: %ld index: %lu\n",
                     _pool_id, _pg_id, node->raft_node_get_id(), next_idx, _first_idx, raft_get_current_idx(), index);
            node->raft_set_end_idx(index);
            raft_send_appendentries(node, index, index);
        }else{
            SPDK_INFOLOG(pg_group, "in pg %lu.%lu , node %d is recovering,  next_idx: %ld first_idx: %ld current_idx: %ld index: %lu\n",
                    _pool_id, _pg_id, node->raft_node_get_id(), next_idx, _first_idx, raft_get_current_idx(), index);
        }
      }
    );
    auto* complete = new disk_append_complete(_first_idx, entry->index, this);
    raft_disk_append_entries(_first_idx, entry->index, complete);
}

void raft_server_t::process_conf_change_add_nonvoting(std::shared_ptr<raft::entry> entry){
    SPDK_INFOLOG(pg_group, "in pg %lu.%lu , process entry type %d, index: %ld \n", _pool_id, _pg_id, entry->type, entry->index);
    raft_configuration config;
    config.ParseFromString(entry->metadata);
    _configuration_manager.begin_catch_up(config);

    for (const auto& node : _configuration_manager.catch_up_nodes()) {
        _core.initialize_learner_progress(node->progress());
        node->raft_node_set_recovering(true);
    }
}

int raft_server_t::raft_send_requestvote(std::shared_ptr<raft_node> node)
{
    assert(node && !raft_is_self(node));
    const auto last = stable_log_index();
    raft_term_t last_term{};
    const bool found = last > 0 && raft_get_entry_term(last, last_term);
    const auto plan = _core.prepare_vote(last, found ? std::optional{last_term} : std::nullopt);
    if (!plan)
        return -EAGAIN;

    auto* request = new msg_requestvote_t();
    request->set_node_id(raft_get_nodeid());
    request->set_pool_id(_pool_id);
    request->set_pg_id(_pg_id);
    request->set_term(plan->term);
    request->set_last_log_idx(plan->last_index);
    request->set_last_log_term(plan->last_term);
    request->set_candidate_id(raft_get_nodeid());
    request->set_prevote(plan->prevote);
    _client.send_vote(this, node->raft_node_get_id(), request);
    return 0;
}

void raft_server_t::_raft_get_entries_from_idx(raft_index_t start_index, raft_index_t end_index, msg_appendentries_t* ae)
{
    std::vector<std::shared_ptr<raft::entry>> entrys;
    int num = end_index - start_index + 1;
    raft_get_log()->log_get_from_idx(start_index, num, entrys);
    SPDK_DEBUGLOG(pg_group, "at [%ld, %ld] get %lu entry\n", start_index, end_index, entrys.size());
    ae->mutable_entries()->Reserve(static_cast<int>(entrys.size()));
    for(auto entry : entrys){
        encode_entry(*entry, *ae->add_entries());
    }
}

std::optional<raft::append_header> raft_server_t::prepare_append(raft_index_t next)
{
    if (next <= 0)
        return std::nullopt;
    raft_term_t term = 0;
    const bool found = next > 1 && raft_get_entry_term(next - 1, term);
    return _core.prepare_append(next, raft_get_current_idx(),
                                found ? std::optional{term} : std::nullopt);
}

std::optional<raft::append_header> raft_server_t::take_heartbeat(
    const std::shared_ptr<raft_node>& node, raft_time_t now)
{
    if (raft_get_op_state() != raft_op_state::RAFT_ACTIVE || raft_is_self(node) ||
        !_core.heartbeat_due(now, node->raft_get_append_time(), raft_get_heartbeat_timeout(),
                            node->raft_get_suppress_heartbeats()))
        return std::nullopt;
    node->raft_set_append_time(now);
    raft_set_election_timer(now);
    const auto next = node->raft_node_get_next_idx();
    if (auto header = prepare_append(next))
        return header;

    // This heartbeat can establish a missing connection before recovery.
    const auto probe = _core.compacted_probe(next, _log->log_get_base_index(), stable_log_index());
    return probe ? prepare_append(*probe) : std::nullopt;
}

msg_appendentries_t* raft_server_t::create_appendentries(std::shared_ptr<raft_node> node,
                                                        raft_index_t next_idx)
{
    assert(node && !raft_is_self(node));
    const auto header = prepare_append(next_idx);
    if (!header)
        return nullptr;

    auto* request = new msg_appendentries_t();
    request->set_node_id(raft_get_nodeid());
    request->set_pool_id(_pool_id);
    request->set_pg_id(_pg_id);
    request->set_term(header->term);
    request->set_leader_commit(header->committed);
    request->set_prev_log_idx(header->previous);
    request->set_prev_log_term(header->previous_term);

    const auto now = utils::get_time();
    node->raft_set_suppress_heartbeats(true);
    node->raft_set_append_time(now);
    raft_set_election_timer(now);
    return request;
}

int raft_server_t::raft_send_appendentries(std::shared_ptr<raft_node> node, raft_index_t start_index, raft_index_t end_index)
{
    msg_appendentries_t*ae = create_appendentries(node, start_index);
    if (!ae)
        return -EAGAIN;

    const auto encode_started_at = std::chrono::steady_clock::now();
    _raft_get_entries_from_idx(start_index, end_index, ae);
    observability::observe_stage(
      "raft", "appendentries_encode",
      std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - encode_started_at).count(),
      0);

    if(_client.send_appendentries(this, node->raft_node_get_id(), ae) != err::E_SUCCESS){
        delete ae;
        node->raft_set_suppress_heartbeats(false);
    }
    return 0;
}

void raft_server_t::stop(raft_complete cb_fn, void* arg){
    if (_stop_result) {
        cb_fn(arg, *_stop_result);
        return;
    }
    _stop_waiters.emplace_back([done = std::move(cb_fn), arg](int rc) { done(arg, rc); });
    if (_stop_waiters.size() > 1)
        return;

    raft_set_op_state(raft_op_state::RAFT_DOWN);
    SPDK_INFOLOG(pg_group, "stop pg %lu.%lu\n", _pool_id, _pg_id);
    auto* drained = new utils::multi_complete(2, 1,
      [this, keep_alive = shared_from_this()](void*, int) {
          _log->drain_appends([this, keep_alive]() {
              stop_processing_entrys(err::PG_SHUTDOWN);
              stop_flush(err::PG_SHUTDOWN);
              _configuration_manager.cancel_change(err::PG_SHUTDOWN);
              auto close_log = [this, keep_alive](int cleanup_rc) {
                  _log->stop([this, keep_alive, cleanup_rc](void*, int close_rc) {
                      const int rc = cleanup_rc ? cleanup_rc : close_rc;
                      _stop_result = rc;
                      auto waiters = std::exchange(_stop_waiters, {});
                      for (const auto& done : waiters)
                          done(rc);
                  }, nullptr);
              };
              if (!_machine->has_snapshot()) {
                  close_log(0);
                  return;
              }

              // RPC contexts retain their own request buffers and ignore
              // replies after RAFT_DOWN. Release the local snapshot here.
              _recovery_delete([close_log = std::move(close_log)](void*, int rc) {
                  close_log(rc);
              }, nullptr);
          });
      }, nullptr);
    _driver_work.drain([drained] { drained->complete(0); });
    _append_entries_buffer.stop([drained] { drained->complete(0); });
}

//清理raft
void raft_server_t::raft_destroy(raft_complete cb_fn, void* arg)
{
    auto stop_done = [this, cb_fn = std::move(cb_fn)](void *arg, int serrno){
        if(serrno != 0){
            cb_fn(arg, serrno);
            return;
        }
        auto shard_id = core_sharded::get_core_sharded().this_shard_id();
        _log->log_destroy(
          shard_id,
          [this, cb_fn = std::move(cb_fn)](void* arg, int rberrno){
            SPDK_INFOLOG(pg_group, "remove log blob done: %s\n", spdk_strerror(rberrno));
            if (rberrno) {
                cb_fn(arg, rberrno);
                return;
            }

            // Keep the recovery metadata until the old log has actually
            // been removed. A failed delete must not erase its HardState.
            clear_persistent_state(*_kv, _pool_id, _pg_id,
              [this, keep_alive = shared_from_this(), cb_fn = std::move(cb_fn), arg](int rc) {
                if (!rc) {
                    _log.reset();
                    _machine.reset();
                }
                cb_fn(arg, rc);
            }, true);
          },
          arg);
    };
    stop(std::move(stop_done), arg);
}

bool raft_entry_is_voting_cfg_change(raft::entry* ety)
{
    return RAFT_LOGTYPE_CONFIGURATION  == ety->type;
}

bool raft_entry_is_cfg_change(std::shared_ptr<raft::entry> ety)
{
    if (!ety) {
        return false;
    }
    return RAFT_LOGTYPE_ADD_NONVOTING_NODE == ety->type ||
           RAFT_LOGTYPE_CONFIGURATION  == ety->type;
}

void raft_server_t::configure_timeouts(int heartbeat, int lease, int election) {
    raft_set_election_timeout(election);
    raft_set_lease_maintenance_grace(lease);
    raft_set_heartbeat_timeout(heartbeat);
}

void raft_server_t::do_recovery(std::shared_ptr<raft_node> node){
    const auto next = node->raft_node_get_next_idx();
    const auto base = _log->log_get_base_index();
    raft_term_t previous_term{};
    const bool has_prefix = next <= 1 || next > base ||
                            raft_get_entry_term(next - 1, previous_term);
    const auto plan = _core.plan_recovery(
        node->progress(), base, _log->first_log_in_cache(),
        recovery_max_entry_num, has_prefix);
    const auto next_idx = plan.first;

    if (plan.source == raft::recovery_source::none) {
        // Only an acknowledgement proves replication.
        node->raft_node_set_recovering(false);
        return;
    }
    if (plan.source == raft::recovery_source::snapshot) {
        _recovery_by_snapshot(node);
        return;
    }
    const auto entry_num = plan.count;
    if (plan.source == raft::recovery_source::cache) {
        std::vector<std::shared_ptr<raft::entry>> entries;
        raft_get_log()->log_get_from_idx(next_idx, entry_num, entries);
        msg_appendentries_t*ae = create_appendentries(node, next_idx);
        if (!ae) {
            node->raft_node_set_recovering(false);
            node->raft_set_suppress_heartbeats(false);
            return;
        }
        SPDK_DEBUGLOG(pg_group, "read %ld entry first: %ld from cache for recovery to node %d. entry_num: %ld\n",
                entries.size(), next_idx, node->raft_node_get_id(), entry_num);
        for(auto entry : entries){
            encode_entry(*entry, *ae->add_entries());
        }
        if(_client.send_appendentries(this, node->raft_node_get_id(), ae) != err::E_SUCCESS){
            delete ae;
            node->raft_set_suppress_heartbeats(false);
        }
        return;
    }

    if (node->recovery_read_in_flight()) {
        return;
    }

    const auto request_term = raft_get_current_term();
    const auto peer = node->raft_node_get_id();
    node->set_recovery_read_in_flight(true);
    _driver_work.begin();
    raft_get_log()->disk_read(next_idx, next_idx + entry_num - 1,
      [this, node = std::move(node), peer, next_idx, request_term]
      (std::vector<raft::entry>&& entries, int rc) {
        node->set_recovery_read_in_flight(false);
        if (owns_leader_completion(request_term) &&
            raft_get_cfg_node(peer) == node) {
            if (node->raft_node_get_next_idx() == next_idx) {
                if (rc || entries.empty()) {
                    node->raft_node_set_recovering(false);
                    node->raft_set_suppress_heartbeats(false);
                } else {
                    auto* request = create_appendentries(node, next_idx);
                    if (!request) {
                        node->raft_node_set_recovering(false);
                        node->raft_set_suppress_heartbeats(false);
                    } else {
                        for (auto& entry : entries)
                            encode_entry(std::move(entry), *request->add_entries());
                        if (_client.send_appendentries(this, peer, request) != err::E_SUCCESS) {
                            delete request;
                            node->raft_set_suppress_heartbeats(false);
                        }
                    }
                }
            } else if (!rc && node->raft_node_is_recovering() &&
                       !_core.sending_snapshot_to(peer) &&
                       !node->raft_get_suppress_heartbeats()) {
                do_recovery(node);
            }
        }
        _driver_work.finish();
      });
}

void raft_server_t::dispatch_recovery(std::shared_ptr<raft_node> node){
    const auto term = raft_get_current_term();
    const auto peer = node->raft_node_get_id();
    if (!owns_leader_completion(term) || raft_get_cfg_node(peer) != node) {
        node->raft_node_set_recovering(false);
        return;
    }

    const auto decision = _core.check_recovery(peer, node->progress());
    const auto matched = node->raft_node_get_match_idx();
    node->raft_node_set_recovering(!decision.finished);
    if (decision.notify_learner) {
        learner_result(0, node);
        if (!owns_leader_completion(term) || raft_get_cfg_node(peer) != node) {
            node->raft_node_set_recovering(false);
            return;
        }
    }
    if (decision.finished) {
        SPDK_DEBUGLOG(pg_group, "end recovery. node %d match_idx: %ld  raft current idx: %ld\n",
                peer, matched, raft_get_current_idx());
        raft_node_process_commit(matched);
        return;
    }
    do_recovery(node);
}

raft_server_t::raft_server_t(raft_client_protocol& client, disk_log* log,
        std::shared_ptr<state_machine> sm_ptr, uint64_t pool_id, uint64_t pg_id
       , kvstore *kv, std::shared_ptr<const pg_event_handlers> events
        )
    : _start_time(0)
    , _election_timer(0)
    , _election_timeout(1000)
    , _heartbeat_timeout(200)
    , _node_id(-1)
    , _lease_maintenance_grace(0)
    , _first_start(false)
    , _machine(sm_ptr)
    , _pool_id(pool_id)
    , _pg_id(pg_id)
    , _pg_name(pg_id_to_name(pool_id, pg_id))
    , _first_idx(0)
    , _client(client)
    , _append_entries_buffer(this)
    , _kv(kv)
    , _op_state(raft_op_state::RAFT_INIT)
    , _nodes_stat()
    , _configuration_manager(_core, _pg_name)
    , _events(events)
    , _disk_io_num(0)
    , _merger_tow_num(0)
    , _merger_five_num(0)
    , _merger_ten_num(0)
    , _merger_twenty_num(0)
    , _merger_fifty_num(0)
    , _merger_hundred_num(0)
{
        raft_randomize_election_timeout();
        _log = log_new(std::move(log));
}

raft_server_t::~raft_server_t()
{
    observability::remove_raft_snapshot(_pool_id, _pg_id);
}

void raft_server_t::refresh_observability() noexcept
{
    const auto current = raft_get_current_idx();
    const auto commit = raft_get_commit_idx();
    const auto applied = raft_get_last_applied_idx();
    observability::observe_raft_snapshot(
      _pool_id,
      _pg_id,
      _proposals.size(),
      _append_entries_buffer.queue_depth(),
      _tasks.size(),
      current >= commit ? current - commit : 0,
      commit >= applied ? commit - applied : 0,
      static_cast<int>(raft_get_identity()));
}

bool raft_server_t::init(
  std::vector<pg::osd_info_t>&& node_list,
  raft_node_id_t current_node,
  int raft_heartbeat_period_time_msec,
  int raft_lease_time_msec,
  int raft_election_timeout_msec,
  uint32_t shard_id,
  bool defer_activation) {
    //这里需要加载log 和 kv

    raft_set_nodeid(current_node);
    node_configuration configuration;
    for(auto& node : node_list){
        if(configuration.find_node(node.node_id))
            continue;
        auto port_it = node.sharded_ports.find(shard_id);
        if (port_it == node.sharded_ports.end() || port_it->second.port == 0) {
            SPDK_ERRLOG(
              "invalid endpoint for raft node %d in pg %lu.%lu: shard %u has no port\n",
              node.node_id,
              _pool_id,
              _pg_id,
              shard_id);
            continue;
        }
        configuration.add_node(
          node.node_id,
          node.address,
          static_cast<int>(port_it->second.port));
    }
    _configuration_manager.add_node_configuration(std::move(configuration));
    const bool queued = save_node_configuration();
    update_nodes_stat(_configuration_manager.get_last_node_configuration());
    configure_timeouts(raft_heartbeat_period_time_msec, raft_lease_time_msec, raft_election_timeout_msec);
    if (!defer_activation)
        raft_set_op_state(raft_op_state::RAFT_ACTIVE);
    return queued;
}

std::shared_ptr<raft::entry> raft_server_t::raft_get_last_applied_entry()
{
    if (raft_get_last_applied_idx() == 0)
        return nullptr;
    return _log->log_get_at_idx(raft_get_last_applied_idx());
}

void raft_server_t::add_raft_membership(const raft_node_info& node, utils::context* complete){
    SPDK_INFOLOG(pg_group, "add node %d %s %d to pg %lu.%lu\n", node.node_id(), node.addr().c_str(),
            node.port(), raft_get_pool_id(), raft_get_pg_id());

    raft_configuration config;

    for(auto& node_stat: _nodes_stat){
        raft_node_info node_info = node_stat.second->raft_get_node_info();

        auto info = config.add_new_nodes();
        *info = std::move(node_info);
    }
    auto info = config.add_new_nodes();
    *info = node;

    std::string buf;
    config.SerializeToString(&buf);

    auto entry_ptr = std::make_shared<raft::entry>();
    entry_ptr->type = RAFT_LOGTYPE_ADD_NONVOTING_NODE;
    entry_ptr->metadata = std::move(buf);

    raft_configuration_entry(entry_ptr, complete);
}

void raft_server_t::remove_raft_membership(const raft_node_info& node, utils::context* complete){
    SPDK_INFOLOG(pg_group, "remove node %d %s %d to pg %lu.%lu\n", node.node_id(), node.addr().c_str(),
            node.port(), raft_get_pool_id(), raft_get_pg_id());

    raft_configuration config;

    for(auto& node_stat: _nodes_stat){
        auto& node_info = node_stat.second->raft_get_node_info();
        if(node_info.node_id() == node.node_id())
            continue;

        auto info = config.add_new_nodes();
        *info = node_info;
    }

    std::string buf;
    config.SerializeToString(&buf);

    auto entry_ptr = std::make_shared<raft::entry>();
    entry_ptr->type = RAFT_LOGTYPE_CONFIGURATION;
    entry_ptr->metadata = std::move(buf);

    raft_configuration_entry(entry_ptr, complete);
}

void raft_server_t::change_raft_membership(std::vector<raft_node_info>&& new_nodes, utils::context* complete){
    raft_configuration config;

    SPDK_INFOLOG(pg_group, "change membership of pg %lu.%lu\n", raft_get_pool_id(), raft_get_pg_id());
    for(auto& new_node : new_nodes){
        auto info = config.add_new_nodes();
        *info = new_node;
        SPDK_INFOLOG(pg_group, "new membership: %d\n", new_node.node_id());
    }

    for(auto& node_stat: _nodes_stat){
        auto& node_info = node_stat.second->raft_get_node_info();

        auto info = config.add_old_nodes();
        *info = node_info;
    }

    std::string buf;
    config.SerializeToString(&buf);

    auto entry_ptr = std::make_shared<raft::entry>();
    if(!_configuration_manager.plan_change(config).added.empty())
        entry_ptr->type = RAFT_LOGTYPE_ADD_NONVOTING_NODE;
    else
        entry_ptr->type = RAFT_LOGTYPE_CONFIGURATION;
    entry_ptr->metadata = std::move(buf);

    raft_configuration_entry(entry_ptr, complete);
}

int raft_server_t::raft_configuration_entry(std::shared_ptr<raft::entry> ety, utils::context *complete){
    if (!_configuration_manager.begin()) {
        auto err_num = err::PG_MEMBERSHIP_CHANGING;
        SPDK_INFOLOG(pg_group, "change the membership of the pg %lu.%lu failed: %s\n",
                raft_get_pool_id(), raft_get_pg_id(), err::string_status(err_num));
        if (complete) {
            complete->complete(err_num);
        }
        return err_num;
    }

    set_cfg_entry_complete(ety, complete);
    auto ret = raft_write_entry(ety, nullptr);
    if (ret != 0) {
        _configuration_manager.reset_change();
        if (complete) {
            complete->complete(ret);
        }
    }
    return ret;
}

int raft_server_t::receive_timeout_now(raft_node_id_t sender, raft_term_t term)
{
    if (raft_get_op_state() != raft_op_state::RAFT_ACTIVE || _core.snapshot_recovery_required() || _log->append_error() ||
        _snapshot_installing || _core.snapshot_creating() || !raft_get_my_node() ||
        !_core.accepts_transfer(sender, term))
        return -EAGAIN;

    // The current leader explicitly authorized the transfer. Start a formal
    // campaign and use the same durable self-vote gate as a normal election.
    raft_randomize_election_timeout();
    raft_set_election_timer(utils::get_time());
    return raft_become_prevoted_candidate();
}

int raft_server_t::raft_send_timeout_now(raft_node_id_t target_node_id){
    timeout_now_request *request = new timeout_now_request();
    request->set_pool_id(_pool_id);
    request->set_pg_id(_pg_id);
    request->set_node_id(raft_get_nodeid());
    request->set_term(raft_get_current_term());

    SPDK_DEBUGLOG(pg_group, "sending timeout_now request to node %d in pg: %lu.%lu \n",
            target_node_id, _pool_id, _pg_id);
    return _client.send_timeout_now(this, target_node_id, request);
}

int raft_server_t::raft_process_timeout_now_reply(timeout_now_response* rsp){
    SPDK_DEBUGLOG(pg_group, "recev timeout_now response from node %d term %ld success %d\n",
            rsp->node_id(), rsp->term(), rsp->success());
    return 0;
}

void raft_server_t::raft_step_down(raft_index_t commit_index){
    raft_become_follower();

    std::optional<raft::transfer_peer> target;
    for (const auto& [id, node] : _nodes_stat) {
        raft::core::consider_transfer_peer(target,
            {id, node->raft_node_get_match_idx(), node->raft_node_is_recovering()},
            raft_get_nodeid(), commit_index);
    }
    if (target)
        raft_send_timeout_now(target->node);
}

bool raft_server_t::refresh_node_endpoints(
  const std::vector<pg::osd_info_t>& osds,
  uint32_t shard_id) {
    const bool changed = _configuration_manager.refresh_node_endpoints(osds, shard_id);
    if (changed && !save_node_configuration())
        SPDK_WARNLOG("persist refreshed raft node endpoints for pg %s failed\n", _pg_name.c_str());
    update_nodes_stat(_configuration_manager.get_last_node_configuration());
    return changed;
}

void raft_server_t::active_raft(){
    SPDK_INFOLOG(pg_group, "activate pg %lu.%lu state from %d to %d\n", _pool_id, _pg_id, int(_op_state), int(raft_op_state::RAFT_ACTIVE));
    if(_op_state == raft_op_state::RAFT_INIT)
        _op_state = raft_op_state::RAFT_ACTIVE;
}

namespace {
struct snapshot_done final : utils::context {
    explicit snapshot_done(google::protobuf::Closure* done) : done(done) {}
    google::protobuf::Closure* done;
    void finish(int) override { done->Run(); }
};
}

void raft_server_t::handle(const msg_appendentries_t* request, msg_appendentries_response_t* response,
                        google::protobuf::Closure* done) {
    struct completion final : utils::context {
        explicit completion(google::protobuf::Closure* done) : done(done) {}
        google::protobuf::Closure* done;
        void finish(int) override { done->Run(); }
    };
    append_entries_to_buffer(request, response, new completion(done));
}

void raft_server_t::handle(const msg_requestvote_t* request, msg_requestvote_response_t* response,
                        google::protobuf::Closure* done) {
    receive_vote(request, response, [done] { done->Run(); });
}

void raft_server_t::handle(const snapshot_check_request* request, snapshot_check_response* response,
                        google::protobuf::Closure* done) {
    raft_recv_snapshot_check(request->node_id(), request, response, new snapshot_done(done));
}

void raft_server_t::handle(const installsnapshot_request* request, installsnapshot_response* response,
                        google::protobuf::Closure* done) {
    raft_recv_installsnapshot(request->node_id(), request, response, new snapshot_done(done));
}

void raft_server_t::handle(const timeout_now_request* request, timeout_now_response* response,
                        google::protobuf::Closure* done) {
    const auto rc = receive_timeout_now(request->node_id(), request->term());
    response->set_node_id(raft_get_nodeid());
    response->set_term(raft_get_current_term());
    response->set_success(rc);
    done->Run();
}

void raft_server_t::handle_heartbeat(const heartbeat_metadata& meta, msg_appendentries_t& request,
                                  msg_appendentries_response_t* response, utils::context* done) {
    request.set_node_id(meta.node_id());
    request.set_pool_id(meta.pool_id());
    request.set_pg_id(meta.pg_id());
    request.set_term(meta.term());
    request.set_prev_log_idx(meta.prev_log_idx());
    request.set_prev_log_term(meta.prev_log_term());
    request.set_leader_commit(meta.leader_commit());
    append_entries_to_buffer(&request, response, done);
}
