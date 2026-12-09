#pragma once

#include "../raft_types.h"

#include <cstddef>
#include <limits>
#include <optional>
#include <utility>
#include <unordered_set>
#include <vector>

typedef enum {
    RAFT_STATE_NONE,
    RAFT_STATE_FOLLOWER,
    RAFT_STATE_CANDIDATE,
    RAFT_STATE_LEADER
} raft_identity;

enum class cfg_state { CFG_NONE, CFG_CATCHING_START, CFG_CATCHING_UP, CFG_JOINT, CFG_UPDATE_NEW_CFG };

namespace raft {

using quorum_counts = std::pair<uint64_t, uint64_t>;

enum class log_match { compatible, missing_tail, compacted, missing_retained, truncate, committed_conflict };

enum class follower_append_action {
    retry, missing_prefix, missing_retained, committed_conflict,
    truncate_and_reject, truncate_and_append, append
};

struct follower_append_plan {
    follower_append_action action;
    int append_offset = 0;
    raft_index_t conflict_index = 0;
};

enum class leader_batch_action { pull_proposals, reject_cache_gap, membership, replicate };

struct leader_batch_plan {
    leader_batch_action action;
    raft_index_t first = 0;
    raft_index_t last = 0;
};

enum class log_write_kind { append, truncate };

struct log_write_task {
    log_write_kind kind;
    raft_index_t first;
    raft_index_t last;
    uint64_t generation;
};

class log_progress {
public:
    raft_index_t last() const { return _last; }
    raft_index_t stable() const { return _stable; }
    bool busy() const { return _writing.has_value(); }
    void restore(raft_index_t last);
    void publish(raft_index_t last);
    std::optional<log_write_task> begin_append(raft_index_t first, raft_index_t last);
    std::optional<log_write_task> begin_truncate(raft_index_t first, raft_index_t committed);
    bool advance(log_write_task task, bool success);

private:
    raft_index_t _last = 0;
    raft_index_t _stable = 0;
    uint64_t _generation = 0;
    std::optional<log_write_task> _writing;
};

enum class replication_reply { accepted, rejected, conflict, invalid_probe, needs_snapshot };
enum class replication_action { ignore, retry, send_snapshot, check_commit, report_failure, invalid };

enum class snapshot_marker { complete = 0, reset_pending = 1, receiving = 2 };
enum class snapshot_reload { invalid, restore_boundary, reset_log, request_snapshot };
enum class snapshot_chunk { reject, begin, resume };

enum class append_reply_action { ignore, accept, advance_term };
enum class append_term_action { reject, accept, follow, advance_term };

enum class tick_action { none, start_prevote, step_down };

enum class recovery_source { none, snapshot, cache, disk };

class peer_progress {
public:
    raft_index_t next() const { return _next; }
    raft_index_t matched() const { return _matched; }
    void probe_from(raft_index_t next);
    void reset_match(raft_index_t index) { _matched = index; }
    void record_durable(raft_index_t index);

private:
    raft_index_t _next = 1;
    raft_index_t _matched = 0;
};

struct hard_state {
    raft_term_t term;
    raft_node_id_t vote;
};

struct vote_request {
    raft_term_t term;
    raft_index_t last_index;
    raft_term_t last_term;
    bool prevote;
};

struct append_header {
    raft_term_t term;
    raft_index_t previous;
    raft_term_t previous_term;
    raft_index_t committed;
};

enum class apply_result { stale, failed, advanced };

struct follower_append {
    raft_term_t term;
    raft_node_id_t leader;
    raft_index_t matched;
    raft_index_t leader_commit;
};

enum class follower_append_result { stale_or_unstable, accepted, committed };

struct apply_task {
    raft_index_t index;
    uint64_t generation;
};

struct snapshot_plan {
    raft_index_t index;
    raft_term_t snapshot_term;
    raft_term_t leader_term;
};

struct snapshot_transfer {
    snapshot_plan boundary;
    raft_node_id_t peer;
    uint64_t generation;
};

struct apply_checkpoint {
    raft_index_t index;
    uint64_t generation;
};

struct apply_ready {
    std::optional<apply_task> entry;
    std::optional<apply_checkpoint> checkpoint;
};

struct transfer_peer {
    raft_node_id_t node;
    raft_index_t matched;
    bool recovering;
};

struct recovery_plan {
    recovery_source source;
    raft_index_t first;
    raft_index_t count;
};

struct recovery_progress {
    bool finished;
    bool notify_learner;
};

enum class proposal_status { accept, not_leader, snapshot_in_progress };

struct proposal_plan {
    proposal_status status;
    raft_term_t term;
};

enum class vote_reply_action { ignore, count, advance_term };

enum class vote_action { wait, start_formal_election, become_leader };

enum class election_action { ignore, step_down, request_votes };

enum class membership_action { ignore, wait, append_joint, append_final, finish, abort };

struct membership_delta {
    std::unordered_set<raft_node_id_t> added;
    std::size_t removed = 0;
};

class membership_change {
public:
    static membership_delta plan(const std::vector<raft_node_id_t>& current,
                                 const std::vector<raft_node_id_t>& target);
    cfg_state state() const { return _state; }
    bool begin();
    void reset();
    void begin_catch_up(membership_delta delta);
    bool awaiting_learner(raft_node_id_t id) const { return _pending_learners.count(id) != 0; }
    static bool learner_is_close(raft_index_t matched, raft_index_t committed);
    membership_action learner_result(raft_node_id_t id, bool success);
    void track_entry(raft_index_t index, bool joint);
    membership_action on_commit(raft_index_t committed) const;

private:
    cfg_state _state = cfg_state::CFG_NONE;
    raft_index_t _index = 0;
    bool _joint_required = false;
    std::unordered_set<raft_node_id_t> _pending_learners;
};

class core {
public:
    cfg_state membership_state() const { return _membership.state(); }
    bool begin_membership() { return _membership.begin(); }
    void cancel_membership() { _membership.reset(); }
    void start_learner_catch_up(membership_delta delta) { _membership.begin_catch_up(std::move(delta)); }
    bool awaiting_learner(raft_node_id_t peer) const { return _membership.awaiting_learner(peer); }
    membership_action learner_completed(raft_node_id_t peer, bool success) {
        return _membership.learner_result(peer, success);
    }
    void configuration_appended(raft_index_t index, bool joint) { _membership.track_entry(index, joint); }
    void final_configuration_queued() { _membership.track_entry(0, false); }
    void resume_membership(raft_index_t index, bool joint) {
        if (joint || index > _commit)
            _membership.track_entry(index, joint);
    }
    membership_action membership_at_commit() const;

    const log_progress& log() const { return _log; }
    void restore_log_tail(raft_index_t last) { _log.restore(last); }
    void cache_log_tail(raft_index_t last) { _log.publish(last); }
    std::optional<log_write_task> start_log_append(raft_index_t first, raft_index_t last) {
        return _log.begin_append(first, last);
    }
    std::optional<log_write_task> start_log_truncate(raft_index_t first) {
        return _log.begin_truncate(first, _commit);
    }
    bool finish_log_write(log_write_task task, bool success) { return _log.advance(task, success); }
    bool can_serve_lease_read() const;
    std::optional<vote_request> prepare_vote(raft_index_t last,
                                             std::optional<raft_term_t> last_term) const;
    std::optional<append_header> prepare_append(raft_index_t next, raft_index_t last,
                                                std::optional<raft_term_t> previous_term) const;
    bool heartbeat_due(raft_time_t now, raft_time_t last, raft_time_t interval, bool suppressed) const {
        return _role == RAFT_STATE_LEADER && term_is_durable() && !suppressed &&
               now >= last && now - last >= interval;
    }
    proposal_plan propose(bool membership_change) const;
    bool can_flush_proposals() const { return _role == RAFT_STATE_LEADER && _log.last() <= _commit; }

    template<typename IsMembership>
    leader_batch_plan plan_leader_batch(raft_index_t cached, IsMembership is_membership) const {
        using action = leader_batch_action;
        if (cached == 0 || cached == _log.last()) return {action::pull_proposals};
        const auto first = _log.last() + 1;
        if (cached < first) return {action::reject_cache_gap, first};
        const auto membership = is_membership(first);
        if (!membership) return {action::reject_cache_gap, first};
        if (*membership) return {action::membership, first, first};
        return {action::replicate, first, cached};
    }

    raft_identity role() const { return _role; }
    raft_node_id_t leader() const { return _leader; }
    std::optional<raft_index_t> compacted_probe(raft_index_t next, raft_index_t first_retained,
                                                raft_index_t durable_tail) const;

    bool prevote() const { return _prevote; }
    bool follow(raft_node_id_t leader = -1);
    bool enter_leadership(raft_node_id_t self);

    raft_term_t term() const { return _term; }
    raft_node_id_t vote() const { return _vote; }
    raft_index_t commit_index() const { return _commit; }

    std::optional<snapshot_plan> prepare_snapshot(std::optional<raft_term_t> applied_term) const;
    std::optional<snapshot_transfer> begin_snapshot_transfer(raft_node_id_t peer,
                                                           std::optional<raft_term_t> applied_term);
    bool snapshot_creating() const { return _sending_snapshot.has_value() && !_snapshot_created; }
    bool snapshot_created(uint64_t generation);
    bool sending_snapshot_to(raft_node_id_t peer) const {
        return _sending_snapshot && _sending_snapshot->peer == peer;
    }
    uint64_t snapshot_transfer_generation() const { return _snapshot_transfer_generation; }
    bool owns_snapshot_reply(raft_node_id_t peer, uint64_t generation) const;
    std::optional<snapshot_plan> snapshot_to_send(raft_node_id_t peer, uint64_t generation) const;
    bool acknowledge_snapshot(raft_node_id_t peer, uint64_t generation, raft_term_t term,
                              bool final, peer_progress& progress);
    void end_snapshot_transfer();
    static snapshot_reload plan_snapshot_reload(raft_index_t index, raft_term_t term,
                                                snapshot_marker marker, raft_index_t next,
                                                raft_index_t first_retained);
    void restore_snapshot_boundary(raft_index_t index, raft_term_t term);
    std::optional<raft_term_t> snapshot_term_at(raft_index_t index) const;

    snapshot_chunk plan_snapshot_chunk(raft_index_t index, raft_term_t snapshot_term,
                                       raft_term_t leader_term) const;
    void begin_snapshot_receive(raft_index_t index, raft_term_t term) {
        _receiving_snapshot = {index, term};
    }
    bool snapshot_recovery_required() const { return _receiving_snapshot.has_value(); }

    bool accepts_snapshot(raft_index_t index, raft_term_t leader_term) const {
        return leader_term >= _term && index >= _commit;
    }

    raft_index_t applied_index() const { return _applied; }
    static std::optional<raft_index_t> recoverable_prefix(
        raft_index_t last_index, raft_index_t compacted,
        std::optional<raft_index_t> applied_checkpoint);

    apply_ready take_apply_ready(bool checkpoint_due);
    void restore_applied(raft_index_t index);
    std::optional<apply_task> begin_apply();
    bool apply_pending() const { return _applying.has_value(); }
    apply_result applied(apply_task task, bool success);

    bool checkpoint_pending() const { return _checkpoint.has_value(); }
    raft_index_t checkpoint_index() const { return _checkpoint_index; }
    std::optional<apply_checkpoint> begin_checkpoint();
    bool advance_checkpoint(apply_checkpoint checkpoint, bool success);

    // Called after HardState has been loaded or the update has been accepted
    // by the persistence layer.
    void restore_term(raft_term_t term) { _term = _durable_term = term; }
    bool observe_term(raft_term_t term);
    bool term_is_durable() const { return _term == _durable_term; }
    hard_state current_hard_state() const { return {_term, _vote}; }
    std::optional<hard_state> take_term_write();
    void advance_term_write(hard_state persisted, bool success);
    bool advance_hard_state(hard_state persisted, bool success);
    void restore_vote(raft_node_id_t vote) { _vote = vote; }
    bool advance_commit(raft_index_t index);

    election_action election_persisted(hard_state persisted, uint64_t generation, bool success);
    bool accepts_transfer(raft_node_id_t sender, raft_term_t term) const {
        return _role == RAFT_STATE_FOLLOWER && _leader >= 0 && sender == _leader && term == _term;
    }

    bool begin_prevote(raft_node_id_t self) { return begin_campaign(true, self); }
    hard_state begin_election(raft_node_id_t self);
    bool record_campaign_vote(raft_node_id_t voter);
    vote_action count_campaign_votes() const;
    uint64_t campaign_generation() const { return _campaign_generation; }
    bool owns_vote_reply(raft_term_t term, bool prevote, uint64_t generation) const {
        return _role == RAFT_STATE_CANDIDATE && term == _term &&
               prevote == _prevote && generation == _campaign_generation;
    }

    vote_reply_action receive_vote_reply(raft_term_t term, bool prevote, bool granted) const;
    bool can_count_votes() const;
    vote_action count_votes(quorum_counts voters, quorum_counts granted) const;
    tick_action tick(raft_time_t elapsed, raft_time_t election_timeout,
                     bool can_campaign, bool has_lease_quorum) const;
    bool owns_follower_completion(raft_term_t term, raft_node_id_t leader) const {
        return _role == RAFT_STATE_FOLLOWER && _term == term && _leader == leader;
    }

    bool owns_leader_completion(raft_term_t term) const {
        return _role == RAFT_STATE_LEADER && term == _term;
    }

    append_reply_action check_append_reply(raft_term_t term, bool allow_termless) const;
    append_term_action check_append_term(raft_term_t term) const;
    bool should_advance_vote_term(raft_term_t term, bool prevote) const {
        return !prevote && term > _term;
    }

    void set_voters(std::vector<raft_node_id_t> current, std::vector<raft_node_id_t> incoming);
    bool is_voter(raft_node_id_t peer) const;

    template<typename Acknowledged>
    bool has_voter_quorum(Acknowledged acknowledged) const {
        return has_quorum(voter_counts(), tally_voters(acknowledged));
    }

    bool vote_protected(raft_node_id_t candidate, raft_time_t leader_age,
                        raft_time_t uptime, raft_time_t timeout, bool freshly_created) const;

    bool can_vote(raft_term_t term, raft_node_id_t candidate, bool prevote) const;
    bool grant_vote(raft_node_id_t candidate, const vote_request& request,
                    raft_index_t local_index, std::optional<raft_term_t> local_term);

    void initialize_peer_progress(raft_node_id_t peer, raft_node_id_t self, peer_progress& progress) const;
    void initialize_learner_progress(peer_progress& progress) const;
    static bool log_is_up_to_date(raft_term_t local_term, raft_index_t local_index,
                                  raft_term_t candidate_term, raft_index_t candidate_index);
    static bool lease_valid(raft_time_t now, raft_time_t expires, raft_time_t effective,
                            raft_time_t timeout, raft_time_t grace, bool allow_grace);
    static bool has_quorum(quorum_counts voters, quorum_counts acknowledgements);

    log_match match_entry(raft_index_t index, raft_index_t last_index, raft_index_t first_retained,
                          std::optional<raft_term_t> local, raft_term_t incoming) const;

    template<typename LocalTerm, typename IncomingTerm>
    follower_append_plan plan_follower_append(raft_index_t previous, raft_term_t previous_term,
                                              raft_index_t first_retained, int count,
                                              LocalTerm local_term, IncomingTerm incoming_term) const {
        using action = follower_append_action;
        if (previous < 0 || previous > _log.last() || count < 0 ||
            previous >= std::numeric_limits<raft_index_t>::max() - count)
            return {action::missing_prefix};
        if (!can_acknowledge_prefix(previous, _log.stable())) return {action::retry};

        if (previous > 0) {
            switch (match_entry(previous, _log.last(), first_retained, local_term(previous), previous_term)) {
            case log_match::missing_tail: return {action::missing_prefix};
            case log_match::missing_retained: return {action::missing_retained, 0, previous};
            case log_match::truncate: return {action::truncate_and_reject, 0, previous};
            case log_match::committed_conflict: return {action::committed_conflict, 0, previous};
            case log_match::compatible:
            case log_match::compacted: break;
            }
        }

        for (int offset = 0; offset < count; ++offset) {
            const auto index = previous + 1 + offset;
            switch (match_entry(index, _log.last(), first_retained, local_term(index), incoming_term(offset))) {
            case log_match::missing_tail: return {action::append, offset};
            case log_match::missing_retained: return {action::missing_retained, offset, index};
            case log_match::truncate: return {action::truncate_and_append, offset, index};
            case log_match::committed_conflict: return {action::committed_conflict, offset, index};
            case log_match::compatible:
            case log_match::compacted: break;
            }
        }
        return {action::append, count};
    }

    static void consider_transfer_peer(std::optional<transfer_peer>& selected,
                                       transfer_peer peer, raft_node_id_t self,
                                       raft_index_t committed);

    recovery_progress check_recovery(raft_node_id_t peer, const peer_progress& progress) const;
    recovery_plan plan_recovery(peer_progress& progress, raft_index_t first_retained,
                                raft_index_t first_cached, raft_index_t batch_size, bool has_prefix = true) const;

    static raft_index_t retry_index(raft_index_t follower_tail, raft_index_t leader_tail);
    static bool confirms_request(raft_index_t reported, raft_index_t previous, int entries) {
        return entries >= 0 && previous >= 0 && reported >= previous &&
               reported - previous == entries;
    }

    replication_action advance_replication(raft_node_id_t peer, peer_progress& progress,
                                           replication_reply reply, raft_index_t first,
                                           raft_index_t current, bool recovering, bool heartbeat) const;

    static bool can_acknowledge_prefix(raft_index_t index, raft_index_t durable_index) {
        return index >= 0 && index <= durable_index;
    }

    follower_append_result advance_follower_append(follower_append append);

    bool commit_from_leader(raft_index_t leader_commit, raft_index_t matched);

    bool can_accept_commit(raft_index_t index, raft_index_t last_index, bool stable) const;

    bool commit_replicated(raft_index_t index, raft_term_t entry_term,
                           quorum_counts voters, quorum_counts stable);

    template<typename DurableMatch>
    bool commit_configured(raft_index_t index, raft_term_t entry_term, DurableMatch matched) {
        const auto durable = [index, &matched](raft_node_id_t voter) { return matched(voter) >= index; };
        return commit_replicated(index, entry_term, voter_counts(), tally_voters(durable));
    }

    bool can_commit(raft_index_t index, raft_term_t entry_term,
                    bool local_stable, quorum_counts voters, quorum_counts stable) const;

private:
    bool transition_role(raft_identity role);
    bool begin_campaign(bool prevote, raft_node_id_t self);
    quorum_counts voter_counts() const { return {_current_voters.size(), _incoming_voters.size()}; }

    template<typename Acknowledged>
    quorum_counts tally_voters(Acknowledged acknowledged) const {
        quorum_counts counts{};
        for (const auto voter : _current_voters) counts.first += acknowledged(voter);
        for (const auto voter : _incoming_voters) counts.second += acknowledged(voter);
        return counts;
    }

    membership_change _membership;
    std::vector<raft_node_id_t> _current_voters;
    std::vector<raft_node_id_t> _incoming_voters;
    log_progress _log;
    raft_identity _role = RAFT_STATE_FOLLOWER;
    raft_node_id_t _leader = -1;
    bool _prevote = false;
    uint64_t _campaign_generation = 0;
    raft_term_t _term = 0;
    raft_term_t _durable_term = 0;
    std::optional<raft_term_t> _term_write_pending;
    raft_node_id_t _vote = -1;
    std::optional<raft_term_t> _durable_campaign;
    std::unordered_set<raft_node_id_t> _campaign_votes;
    raft_index_t _commit = 0;
    raft_index_t _applied = 0;
    uint64_t _apply_generation = 0;
    std::optional<apply_task> _applying;
    raft_index_t _checkpoint_index = 0;
    uint64_t _checkpoint_generation = 0;
    std::optional<apply_checkpoint> _checkpoint;
    std::optional<raft_index_t> _read_barrier;
    raft_index_t _snapshot_index = 0;
    raft_term_t _snapshot_term = 0;
    std::optional<std::pair<raft_index_t, raft_term_t>> _receiving_snapshot;
    uint64_t _snapshot_transfer_generation = 0;
    std::optional<snapshot_transfer> _sending_snapshot;
    bool _snapshot_created = false;
};

} // namespace raft
