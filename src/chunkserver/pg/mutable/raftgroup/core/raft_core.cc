#include "raft_core.h"

#include <algorithm>
#include <cassert>

namespace raft {

bool core::transition_role(raft_identity role)
{
    if (_role != role)
        _read_barrier.reset();
    return std::exchange(_role, role) != role;
}

bool core::follow(raft_node_id_t leader)
{
    _leader = leader;
    return transition_role(RAFT_STATE_FOLLOWER);
}

bool core::enter_leadership(raft_node_id_t self)
{
    if (!transition_role(RAFT_STATE_LEADER))
        return false;
    _leader = self;
    _read_barrier = _log.last() + 1;
    return true;
}

bool core::observe_term(raft_term_t term)
{
    if (term <= _term)
        return false;
    _term = term;
    _vote = -1;
    return true;
}

void core::initialize_peer_progress(raft_node_id_t peer, raft_node_id_t self, peer_progress& progress) const
{
    progress.reset_match(0);
    if (peer != self)
        progress.probe_from(_log.last() + 1);
}

void core::initialize_learner_progress(peer_progress& progress) const
{
    progress.probe_from(_log.last() + 1);
}

membership_action core::membership_at_commit() const
{
    const auto action = _membership.on_commit(_commit);
    return action == membership_action::append_final && snapshot_creating() ? membership_action::wait : action;
}

bool core::can_serve_lease_read() const
{
    return _role == RAFT_STATE_LEADER && term_is_durable() && _read_barrier &&
           _applied >= *_read_barrier && _applied == _commit;
}

std::optional<vote_request> core::prepare_vote(
    raft_index_t last, std::optional<raft_term_t> last_term) const
{
    if (!can_count_votes() || last < 0 || (last > 0 && !last_term))
        return std::nullopt;
    return vote_request{_term, last, last_term.value_or(0), _prevote};
}

std::optional<append_header> core::prepare_append(
    raft_index_t next, raft_index_t last, std::optional<raft_term_t> previous_term) const
{
    if (_role != RAFT_STATE_LEADER || !term_is_durable() || next <= 0 ||
        next - 1 > last || (next > 1 && !previous_term))
        return std::nullopt;
    return append_header{_term, next - 1, previous_term.value_or(0), _commit};
}

std::optional<raft_index_t> core::compacted_probe(raft_index_t next, raft_index_t first_retained,
                                                 raft_index_t durable_tail) const
{
    if (_role != RAFT_STATE_LEADER || !term_is_durable() || next <= 1 || next > first_retained ||
        durable_tail < first_retained - 1)
        return std::nullopt;
    return durable_tail + 1;
}

proposal_plan core::propose(bool membership_change) const
{
    if (_role != RAFT_STATE_LEADER || !term_is_durable())
        return {proposal_status::not_leader, _term};
    if (membership_change && snapshot_creating())
        return {proposal_status::snapshot_in_progress, _term};
    return {proposal_status::accept, _term};
}

bool membership_change::begin()
{
    if (_state != cfg_state::CFG_NONE)
        return false;
    _state = cfg_state::CFG_CATCHING_START;
    return true;
}

void membership_change::reset()
{
    _state = cfg_state::CFG_NONE;
    _index = 0;
    _pending_learners.clear();
}

membership_delta membership_change::plan(const std::vector<raft_node_id_t>& current,
                                         const std::vector<raft_node_id_t>& target)
{
    const std::unordered_set<raft_node_id_t> previous(current.begin(), current.end());
    const std::unordered_set<raft_node_id_t> next(target.begin(), target.end());
    membership_delta delta;
    for (const auto peer : next) {
        if (previous.count(peer) == 0)
            delta.added.insert(peer);
    }
    for (const auto peer : previous)
        delta.removed += next.count(peer) == 0;
    return delta;
}

void membership_change::begin_catch_up(membership_delta delta)
{
    _state = cfg_state::CFG_CATCHING_UP;
    _joint_required = delta.removed + delta.added.size() > 1;
    _pending_learners = std::move(delta.added);
}

bool membership_change::learner_is_close(raft_index_t matched, raft_index_t committed)
{
    constexpr raft_index_t max_lag = 200;
    return matched >= committed || committed - matched < max_lag;
}

membership_action membership_change::learner_result(raft_node_id_t id, bool success)
{
    if (_state != cfg_state::CFG_CATCHING_UP || !awaiting_learner(id))
        return membership_action::ignore;
    if (!success)
        return membership_action::abort;
    _pending_learners.erase(id);
    if (!_pending_learners.empty())
        return membership_action::wait;
    return _joint_required ? membership_action::append_joint : membership_action::append_final;
}

void membership_change::track_entry(raft_index_t index, bool joint)
{
    _state = joint ? cfg_state::CFG_JOINT : cfg_state::CFG_UPDATE_NEW_CFG;
    _index = index;
}

membership_action membership_change::on_commit(raft_index_t committed) const
{
    if (_index <= 0 || _index > committed)
        return membership_action::ignore;
    if (_state == cfg_state::CFG_JOINT)
        return membership_action::append_final;
    return _state == cfg_state::CFG_UPDATE_NEW_CFG ? membership_action::finish
                                                   : membership_action::ignore;
}

void log_progress::restore(raft_index_t last)
{
    _last = _stable = last;
    _writing.reset();
}

void log_progress::publish(raft_index_t last)
{
    assert(last >= _last);
    _last = last;
}

std::optional<log_write_task> log_progress::begin_append(raft_index_t first, raft_index_t last)
{
    if (busy() || first <= 0 || first - 1 != _stable || first > last || last != _last)
        return std::nullopt;
    return _writing = log_write_task{log_write_kind::append, first, last, ++_generation};
}

std::optional<log_write_task> log_progress::begin_truncate(raft_index_t first, raft_index_t committed)
{
    if (busy() || first <= committed || first > _stable)
        return std::nullopt;
    return _writing = log_write_task{log_write_kind::truncate, first, _last, ++_generation};
}

bool log_progress::advance(log_write_task task, bool success)
{
    if (!_writing || _writing->generation != task.generation || _writing->kind != task.kind ||
        _writing->first != task.first || _writing->last != task.last)
        return false;
    _writing.reset();
    if (success) {
        if (task.kind == log_write_kind::append)
            _stable = task.last;
        else
            _stable = _last = task.first - 1;
    }
    return true;
}

void peer_progress::probe_from(raft_index_t next)
{
    _next = std::max(raft_index_t{1}, next);
}

void peer_progress::record_durable(raft_index_t index)
{
    _matched = std::max(_matched, index);
}

bool core::advance_commit(raft_index_t index)
{
    if (index <= _commit || index > _log.stable())
        return false;
    _commit = index;
    return true;
}

election_action core::election_persisted(hard_state persisted, uint64_t generation, bool success)
{
    if (!owns_vote_reply(persisted.term, false, generation) || persisted.vote != _vote ||
        _durable_campaign == persisted.term)
        return election_action::ignore;
    if (!advance_hard_state(persisted, success))
        return election_action::step_down;
    _durable_campaign = persisted.term;
    return election_action::request_votes;
}

tick_action core::tick(raft_time_t elapsed, raft_time_t election_timeout,
                       bool can_campaign, bool has_lease_quorum) const
{
    if (_role == RAFT_STATE_LEADER)
        return has_lease_quorum ? tick_action::none : tick_action::step_down;
    if (can_campaign && !snapshot_recovery_required() && elapsed >= election_timeout)
        return tick_action::start_prevote;
    return tick_action::none;
}

bool core::begin_campaign(bool prevote, raft_node_id_t self)
{
    _leader = -1;
    const bool changed = transition_role(RAFT_STATE_CANDIDATE);
    ++_campaign_generation;
    _prevote = prevote;
    _durable_campaign.reset();
    _campaign_votes.clear();
    _campaign_votes.insert(self);
    return changed;
}

hard_state core::begin_election(raft_node_id_t self)
{
    observe_term(_term + 1);
    _vote = self;
    begin_campaign(false, self);
    return current_hard_state();
}

bool core::record_campaign_vote(raft_node_id_t voter)
{
    return can_count_votes() && is_voter(voter) && _campaign_votes.insert(voter).second;
}

vote_action core::count_campaign_votes() const
{
    const auto voted = [this](raft_node_id_t voter) { return _campaign_votes.count(voter) != 0; };
    return count_votes(voter_counts(), tally_voters(voted));
}

void core::set_voters(std::vector<raft_node_id_t> current, std::vector<raft_node_id_t> incoming)
{
    const auto normalize = [](auto& voters) {
        std::sort(voters.begin(), voters.end());
        voters.erase(std::unique(voters.begin(), voters.end()), voters.end());
    };
    normalize(current);
    normalize(incoming);
    _current_voters = std::move(current);
    _incoming_voters = std::move(incoming);
}

bool core::is_voter(raft_node_id_t peer) const
{
    return std::binary_search(_current_voters.begin(), _current_voters.end(), peer) ||
           std::binary_search(_incoming_voters.begin(), _incoming_voters.end(), peer);
}

vote_reply_action core::receive_vote_reply(raft_term_t term, bool prevote, bool granted) const
{
    if (_role != RAFT_STATE_CANDIDATE || _prevote != prevote)
        return vote_reply_action::ignore;
    if (term > _term)
        return vote_reply_action::advance_term;
    if (term != _term || !granted || !can_count_votes())
        return vote_reply_action::ignore;
    return vote_reply_action::count;
}

bool core::can_count_votes() const
{
    return _role == RAFT_STATE_CANDIDATE && (_prevote || _durable_campaign == _term);
}

vote_action core::count_votes(quorum_counts voters, quorum_counts granted) const
{
    if (!can_count_votes() || !has_quorum(voters, granted))
        return vote_action::wait;
    return _prevote ? vote_action::start_formal_election : vote_action::become_leader;
}

std::optional<raft_index_t> core::recoverable_prefix(
    raft_index_t last_index, raft_index_t compacted,
    std::optional<raft_index_t> applied_checkpoint)
{
    if (compacted < 0 || last_index < compacted)
        return std::nullopt;
    return std::clamp(applied_checkpoint.value_or(compacted), compacted, last_index);
}

std::optional<snapshot_plan> core::prepare_snapshot(std::optional<raft_term_t> applied_term) const
{
    if (_role != RAFT_STATE_LEADER || !term_is_durable() || _applying || _applied <= 0 ||
        !applied_term || *applied_term <= 0 || *applied_term > _term)
        return std::nullopt;
    return snapshot_plan{_applied, *applied_term, _term};
}

std::optional<snapshot_transfer> core::begin_snapshot_transfer(
    raft_node_id_t peer, std::optional<raft_term_t> applied_term)
{
    if (_sending_snapshot || peer < 0)
        return std::nullopt;
    const auto boundary = prepare_snapshot(applied_term);
    if (!boundary)
        return std::nullopt;
    _sending_snapshot = snapshot_transfer{*boundary, peer, ++_snapshot_transfer_generation};
    return _sending_snapshot;
}

bool core::snapshot_created(uint64_t generation)
{
    if (!snapshot_creating() || _sending_snapshot->generation != generation ||
        !owns_leader_completion(_sending_snapshot->boundary.leader_term))
        return false;
    _snapshot_created = true;
    return true;
}

bool core::owns_snapshot_reply(raft_node_id_t peer, uint64_t generation) const
{
    return _snapshot_created && sending_snapshot_to(peer) && _sending_snapshot->generation == generation;
}

std::optional<snapshot_plan> core::snapshot_to_send(raft_node_id_t peer, uint64_t generation) const
{
    if (!owns_snapshot_reply(peer, generation) ||
        !owns_leader_completion(_sending_snapshot->boundary.leader_term))
        return std::nullopt;
    return _sending_snapshot->boundary;
}

bool core::acknowledge_snapshot(raft_node_id_t peer, uint64_t generation, raft_term_t term,
                                bool final, peer_progress& progress)
{
    const auto snapshot = snapshot_to_send(peer, generation);
    if (!snapshot || term != snapshot->leader_term)
        return false;
    if (final) {
        progress.record_durable(snapshot->index);
        progress.probe_from(progress.matched() + 1);
        end_snapshot_transfer();
    }
    return true;
}

void core::end_snapshot_transfer()
{
    _sending_snapshot.reset();
    _snapshot_created = false;
}

snapshot_reload core::plan_snapshot_reload(raft_index_t index, raft_term_t term,
                                           snapshot_marker marker, raft_index_t next,
                                           raft_index_t first_retained)
{
    if (index <= 0 || term <= 0)
        return snapshot_reload::invalid;
    switch (marker) {
    case snapshot_marker::receiving:
        return snapshot_reload::request_snapshot;
    case snapshot_marker::reset_pending:
        return snapshot_reload::reset_log;
    case snapshot_marker::complete:
        if (next > 1 && first_retained <= index)
            return snapshot_reload::invalid;
        return snapshot_reload::restore_boundary;
    }
    return snapshot_reload::invalid;
}

snapshot_chunk core::plan_snapshot_chunk(raft_index_t index, raft_term_t snapshot_term,
                                         raft_term_t leader_term) const
{
    if (index <= 0 || snapshot_term <= 0 || snapshot_term > leader_term ||
        !accepts_snapshot(index, leader_term) ||
        (index == _snapshot_index && snapshot_term != _snapshot_term))
        return snapshot_chunk::reject;
    if (!_receiving_snapshot)
        return snapshot_chunk::begin;
    const auto [receiving_index, receiving_term] = *_receiving_snapshot;
    if (index < receiving_index || (index == receiving_index && snapshot_term != receiving_term))
        return snapshot_chunk::reject;
    return index == receiving_index ? snapshot_chunk::resume : snapshot_chunk::begin;
}

void core::restore_snapshot_boundary(raft_index_t index, raft_term_t term)
{
    assert(index >= _commit);
    _applying.reset();
    _receiving_snapshot.reset();
    _snapshot_index = _commit = _applied = _checkpoint_index = index;
    _checkpoint.reset();
    _snapshot_term = term;
}

std::optional<raft_term_t> core::snapshot_term_at(raft_index_t index) const
{
    if (index > 0 && index == _snapshot_index)
        return _snapshot_term;
    return std::nullopt;
}

void core::restore_applied(raft_index_t index)
{
    assert(index >= 0 && index <= _commit);
    _applying.reset();
    _applied = _checkpoint_index = index;
    _checkpoint.reset();
}

apply_ready core::take_apply_ready(bool checkpoint_due)
{
    if (snapshot_creating())
        return {};
    // Checkpoint the prefix already applied before issuing the next entry.
    const auto checkpoint = checkpoint_due ? begin_checkpoint() : std::nullopt;
    return {begin_apply(), checkpoint};
}

std::optional<apply_task> core::begin_apply()
{
    if (snapshot_creating() || snapshot_recovery_required() || _applying || _applied >= _commit)
        return std::nullopt;
    _applying = apply_task{_applied + 1, ++_apply_generation};
    return _applying;
}

apply_result core::applied(apply_task task, bool success)
{
    if (!_applying || _applying->generation != task.generation || _applying->index != task.index)
        return apply_result::stale;
    _applying.reset();
    if (!success)
        return apply_result::failed;
    _applied = task.index;
    return apply_result::advanced;
}

std::optional<apply_checkpoint> core::begin_checkpoint()
{
    if (snapshot_recovery_required() || _checkpoint || _applied <= _checkpoint_index)
        return std::nullopt;
    _checkpoint = apply_checkpoint{_applied, ++_checkpoint_generation};
    return _checkpoint;
}

bool core::advance_checkpoint(apply_checkpoint checkpoint, bool success)
{
    if (!_checkpoint || _checkpoint->generation != checkpoint.generation ||
        _checkpoint->index != checkpoint.index)
        return false;
    _checkpoint.reset();
    if (!success)
        return false;
    _checkpoint_index = checkpoint.index;
    return true;
}

append_reply_action core::check_append_reply(raft_term_t term, bool allow_termless) const
{
    if (_role != RAFT_STATE_LEADER)
        return append_reply_action::ignore;
    if (term > _term)
        return append_reply_action::advance_term;
    if (term == _term || (term == 0 && allow_termless))
        return append_reply_action::accept;
    return append_reply_action::ignore;
}

append_term_action core::check_append_term(raft_term_t term) const
{
    if (term > _term)
        return append_term_action::advance_term;
    if (term < _term || _role == RAFT_STATE_LEADER)
        return append_term_action::reject;
    if (_role == RAFT_STATE_CANDIDATE)
        return append_term_action::follow;
    return append_term_action::accept;
}

bool core::vote_protected(raft_node_id_t candidate, raft_time_t leader_age,
                          raft_time_t uptime, raft_time_t timeout, bool freshly_created) const
{
    return _role == RAFT_STATE_LEADER ||
           (_leader != -1 && _leader != candidate && leader_age < timeout) ||
           (!freshly_created && uptime < timeout);
}

std::optional<hard_state> core::take_term_write()
{
    if (term_is_durable() || _term_write_pending == _term)
        return std::nullopt;
    _term_write_pending = _term;
    return current_hard_state();
}

void core::advance_term_write(hard_state persisted, bool success)
{
    if (_term_write_pending != persisted.term)
        return;
    _term_write_pending.reset();
    advance_hard_state(persisted, success);
}

bool core::advance_hard_state(hard_state persisted, bool success)
{
    if (!success || persisted.term != _term || persisted.vote != _vote)
        return false;
    _durable_term = persisted.term;
    return true;
}

bool core::can_vote(raft_term_t term, raft_node_id_t candidate, bool prevote) const
{
    return term >= _term && (prevote || _vote == -1 || _vote == candidate);
}

bool core::grant_vote(raft_node_id_t candidate, const vote_request& request,
                      raft_index_t local_index, std::optional<raft_term_t> local_term)
{
    if (snapshot_recovery_required() || !local_term || (!request.prevote && request.term != _term) ||
        !can_vote(request.term, candidate, request.prevote) ||
        !log_is_up_to_date(*local_term, local_index, request.last_term, request.last_index))
        return false;
    if (!request.prevote) {
        _vote = candidate;
        _leader = -1;
    }
    return true;
}

bool core::log_is_up_to_date(raft_term_t local_term, raft_index_t local_index,
                             raft_term_t candidate_term, raft_index_t candidate_index)
{
    return local_term < candidate_term ||
           (local_term == candidate_term && local_index <= candidate_index);
}

bool core::lease_valid(raft_time_t now, raft_time_t expires, raft_time_t effective,
                       raft_time_t timeout, raft_time_t grace, bool allow_grace)
{
    if (!allow_grace)
        return now < expires;
    // A new peer has one election timeout to establish its initial lease.
    return now < expires + grace || now - effective < timeout + grace;
}

bool core::has_quorum(quorum_counts voters, quorum_counts acknowledgements)
{
    const auto [current, incoming] = voters;
    const auto [current_acks, incoming_acks] = acknowledgements;
    return current_acks <= current && incoming_acks <= incoming &&
           current_acks > current / 2 && (incoming == 0 || incoming_acks > incoming / 2);
}

log_match core::match_entry(raft_index_t index, raft_index_t last_index,
                            raft_index_t first_retained,
                            std::optional<raft_term_t> local, raft_term_t incoming) const
{
    if (!local) {
        if (index > last_index)
            return log_match::missing_tail;
        if (index < first_retained && index <= _commit)
            return log_match::compacted;
        return log_match::missing_retained;
    }
    if (*local == incoming)
        return log_match::compatible;
    return index <= _commit ? log_match::committed_conflict : log_match::truncate;
}

void core::consider_transfer_peer(std::optional<transfer_peer>& selected,
                                  transfer_peer peer, raft_node_id_t self,
                                  raft_index_t committed)
{
    if (peer.node == self || peer.recovering || peer.matched < committed)
        return;
    if (!selected || peer.matched > selected->matched ||
        (peer.matched == selected->matched && peer.node < selected->node))
        selected = peer;
}

recovery_progress core::check_recovery(raft_node_id_t peer, const peer_progress& progress) const
{
    const bool finished = progress.matched() == _log.last();
    const bool notify = _membership.state() == cfg_state::CFG_CATCHING_UP &&
                        _membership.awaiting_learner(peer) &&
                        (finished || membership_change::learner_is_close(progress.matched(), _commit));
    return {finished, notify};
}

recovery_plan core::plan_recovery(peer_progress& progress, raft_index_t first_retained,
                                  raft_index_t first_cached, raft_index_t batch_size, bool has_prefix) const
{
    const auto last = _log.last();
    const auto next = std::clamp(progress.next(), raft_index_t{1}, last + 1);
    progress.probe_from(next);
    if (next < first_retained || (next > 1 && next <= first_retained && !has_prefix))
        return {recovery_source::snapshot, next, 0};
    if (next > last)
        return {recovery_source::none, next, 0};
    if (next >= first_cached)
        return {recovery_source::cache, next, std::min(batch_size, last - next + 1)};
    const auto end = std::min(last, first_cached - 1);
    return {recovery_source::disk, next, std::min(batch_size, end - next + 1)};
}

raft_index_t core::retry_index(raft_index_t follower_tail, raft_index_t leader_tail)
{
    return std::clamp(follower_tail, raft_index_t{0}, leader_tail) + 1;
}

replication_action core::advance_replication(raft_node_id_t peer, peer_progress& progress,
                                             replication_reply reply, raft_index_t first,
                                             raft_index_t current, bool recovering, bool heartbeat) const
{
    if (reply == replication_reply::needs_snapshot) {
        progress.reset_match(0);
        return replication_action::send_snapshot;
    }
    if (sending_snapshot_to(peer))
        return replication_action::ignore;

    switch (reply) {
    case replication_reply::conflict:
    case replication_reply::invalid_probe:
        progress.probe_from(retry_index(current, _log.last()));
        return reply == replication_reply::invalid_probe && recovering
                 ? replication_action::ignore : replication_action::retry;
    case replication_reply::rejected:
        if (!recovering || progress.next() > current)
            progress.probe_from(retry_index(current, _log.last()));
        return recovering || (first > 1 && first - 1 > current)
                 ? replication_action::retry : replication_action::report_failure;
    case replication_reply::accepted: {
        if (current < 0 || current > _log.last())
            return replication_action::invalid;
        const bool behind = heartbeat && current < _log.stable();
        if (current < progress.matched() || (!recovering && !behind && current == progress.matched()))
            return replication_action::ignore;
        progress.probe_from(current + 1);
        progress.record_durable(current);
        if (recovering || behind)
            return replication_action::retry;
        return heartbeat ? replication_action::ignore : replication_action::check_commit;
    }
    case replication_reply::needs_snapshot:
        break;
    }
    return replication_action::invalid;
}

follower_append_result core::advance_follower_append(follower_append append)
{
    if (!owns_follower_completion(append.term, append.leader) || !term_is_durable() || _log.busy() ||
        snapshot_recovery_required() || !can_acknowledge_prefix(append.matched, _log.stable()))
        return follower_append_result::stale_or_unstable;
    if (commit_from_leader(append.leader_commit, append.matched))
        return follower_append_result::committed;
    return follower_append_result::accepted;
}

bool core::commit_from_leader(raft_index_t leader_commit, raft_index_t matched)
{
    const auto target = std::min(leader_commit, matched);
    if (_role != RAFT_STATE_FOLLOWER || !term_is_durable() || snapshot_recovery_required() ||
        !can_accept_commit(target, _log.stable(), can_acknowledge_prefix(matched, _log.stable())))
        return false;
    return advance_commit(target);
}

bool core::can_accept_commit(raft_index_t index, raft_index_t last_index, bool stable) const
{
    return stable && index > _commit && index <= last_index;
}

bool core::commit_replicated(raft_index_t index, raft_term_t entry_term,
                             quorum_counts voters, quorum_counts stable)
{
    if (_role != RAFT_STATE_LEADER || !term_is_durable() ||
        !can_commit(index, entry_term, index <= _log.stable(), voters, stable))
        return false;
    return advance_commit(index);
}

bool core::can_commit(raft_index_t index, raft_term_t entry_term, bool local_stable,
                      quorum_counts voters, quorum_counts stable) const
{
    return index > _commit && entry_term == _term && local_stable && has_quorum(voters, stable);
}

} // namespace raft
