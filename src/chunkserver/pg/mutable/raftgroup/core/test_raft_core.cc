#include "raft_core.h"
#include "../driver_work.h"

#include <algorithm>
#include <array>
#include <cstdlib>
#include <iostream>
#include <map>
#include <random>

static void require(bool condition, const char* message)
{
    if (!condition) {
        std::cerr << message << '\n';
        std::exit(EXIT_FAILURE);
    }
}

static void test_partition_and_restart()
{
    std::array<raft::core, 3> nodes;
    auto& isolated = nodes[0];
    isolated.restore_term(1);
    isolated.enter_leadership(1);
    require(!isolated.can_commit(1, 1, true, {3, 0}, {1, 0}),
            "an isolated leader cannot commit its durable suffix");

    auto& candidate = nodes[1];
    auto& voter = nodes[2];
    candidate.restore_term(1);
    const auto ballot = candidate.begin_election(2);
    require(candidate.count_votes({3, 0}, {2, 0}) == raft::vote_action::wait,
            "peer acknowledgement cannot bypass delayed self-vote persistence");

    voter.observe_term(2);
    require(voter.can_vote(2, 2, false), "reachable voter accepts the candidate");
    voter.restore_vote(2);
    voter.advance_hard_state({2, voter.vote()}, true);
    candidate.advance_hard_state({2, candidate.vote()}, true);
    require(candidate.election_persisted(ballot, candidate.campaign_generation(), true) == raft::election_action::request_votes,
            "the successful self-vote flush starts a formal campaign");
    require(candidate.count_votes({3, 0}, {2, 0}) == raft::vote_action::become_leader,
            "the reachable majority elects a new leader");
    candidate.enter_leadership(2);

    // Restart the voter from its disk image. Deliver an old request and a
    // competing same-term request after restart.
    voter = raft::core{};
    voter.restore_term(2);
    voter.restore_vote(2);
    require(!voter.can_vote(1, 1, false) && !voter.can_vote(2, 1, false),
            "restart cannot enable a second vote for a competing leader");

    require(!candidate.can_commit(1, 1, true, {3, 0}, {2, 0}),
            "replication alone does not commit the previous term directly");
    require(candidate.can_commit(2, 2, true, {3, 0}, {2, 0}),
            "a replicated current-term entry commits the prefix");
    candidate.restore_log_tail(2);
    candidate.advance_commit(2);
    require(isolated.match_entry(1, 1, 1, 1, 2) == raft::log_match::truncate,
            "the isolated replica can replace its uncommitted suffix");
    require(candidate.match_entry(2, 2, 1, 2, 1) == raft::log_match::committed_conflict,
            "a delayed conflicting entry cannot overwrite committed data");
}

static void test_reordered_joint_replication()
{
    // Voters are {0,1,2} and {0,3,4}. Node 0 is the leader. An event
    // for a follower models delivery of a response after its disk flush.
    std::mt19937 schedule(0x0A111570);
    for (int run = 0; run < 128; ++run) {
        raft::core leader;
        leader.restore_term(4);
        leader.enter_leadership(0);
        leader.cache_log_tail(2);
        const auto local_write = leader.start_log_append(1, 2);
        require(local_write.has_value(), "publish the current-term batch before dispatching replication");
        std::array<raft::peer_progress, 5> progress{};
        std::array<std::pair<int, raft_index_t>, 10> events{{
            {0, 2}, {1, 1}, {1, 2}, {1, 2}, {2, 1},
            {3, 1}, {3, 2}, {3, 2}, {4, 1}, {4, 3}
        }};
        std::shuffle(events.begin(), events.end(), schedule);
        bool local_flush = false;
        bool current_peer = false;
        bool incoming_peer = false;
        for (const auto& [node, index] : events) {
            auto& peer = progress[node];
            const auto previous = peer.matched();
            if (node == 0) {
                local_flush = true;
                require(leader.finish_log_write(*local_write, true), "the local flush completes the batch");
                peer.record_durable(index);
            } else {
                leader.advance_replication(node, peer, raft::replication_reply::accepted, 1, index, false, false);
            }
            require(peer.matched() >= previous && peer.matched() <= 2,
                    "reordered responses preserve bounded durable match");
            current_peer |= node == 1 && index == 2;
            incoming_peer |= node == 3 && index == 2;
            const raft::quorum_counts durable{
                (progress[0].matched() == 2) + (progress[1].matched() == 2) + (progress[2].matched() == 2),
                (progress[0].matched() == 2) + (progress[3].matched() == 2) + (progress[4].matched() == 2)
            };
            leader.commit_replicated(2, 4, {3, 3}, durable);
            require(leader.commit_index() == (local_flush && current_peer && incoming_peer ? 2 : 0),
                    "commit requires local durability and both voter majorities under reordering");
        }
    }
}

static void test_log_write_generations()
{
    raft::core follower;
    follower.restore_term(3);
    follower.follow(4);
    const auto& log = follower.log();
    follower.restore_log_tail(8);
    require(follower.commit_from_leader(5, 8), "set up a committed prefix");
    require(!follower.start_log_truncate(5), "cannot truncate committed data");
    const auto truncate = follower.start_log_truncate(6);
    require(truncate.has_value() && log.busy() && log.last() == 8 && log.stable() == 8,
            "the old suffix remains visible until truncate completes");
    require(!follower.start_log_append(9, 9), "an append cannot overlap a suffix mutation");
    require(follower.finish_log_write(*truncate, false) && log.last() == 8 && log.stable() == 8,
            "failed truncation does not move either boundary");
    const auto retry = follower.start_log_truncate(6);
    require(retry.has_value() && !follower.finish_log_write(*truncate, true), "a late completion cannot finish a retry");
    require(follower.finish_log_write(*retry, true) && log.last() == 5 && log.stable() == 5,
            "successful truncation removes the old durable suffix");
    follower.cache_log_tail(7);
    require(!follower.start_log_append(7, 7), "the storage task cannot skip the first unstable entry");
    const auto append = follower.start_log_append(6, 7);
    require(append.has_value(), "publish a replacement suffix");
    follower.observe_term(4);
    require(follower.finish_log_write(*append, true) && log.stable() == 7,
            "role and term changes do not undo successful physical writes");
    require(follower.advance_follower_append({3, 4, 7, 7}) == raft::follower_append_result::stale_or_unstable &&
            follower.commit_index() == 5, "an old leader cannot authorize acknowledgement or commit");
    follower.cache_log_tail(8);
    const auto pending = follower.start_log_append(8, 8);
    require(pending.has_value(), "dispatch an append before resetting the log");
    follower.restore_log_tail(10);
    require(!follower.finish_log_write(*pending, true) && log.last() == 10 && log.stable() == 10,
            "a previous log generation cannot overwrite the restored snapshot boundary");
}

static void test_replication_with_delayed_storage()
{
    enum class event { receive, flush, acknowledge };
    struct message {
        event type;
        bool success;
        int incarnation;
        std::optional<raft::log_write_task> write = std::nullopt;
    };
    std::multimap<int, message> queue;
    std::array<raft::core, 3> nodes;
    std::array<raft_index_t, 3> disk{1, 0, 0};
    nodes[0].restore_term(2);
    nodes[0].enter_leadership(0);
    nodes[0].restore_log_tail(disk[0]);
    nodes[1].restore_term(2);
    nodes[1].follow(0);
    raft::peer_progress progress;
    int incarnation = 0;

    // Node 2 is partitioned. Node 1 receives an append, crashes before
    // flushing it, and then receives two attempts after recovery.
    queue.emplace(1, message{event::receive, true, 0});
    for (int tick = 0; tick <= 10; ++tick) {
        if (tick == 2) {
            ++incarnation;
            nodes[1] = raft::core{};
            nodes[1].restore_term(2);
            nodes[1].follow(0);
            require(disk[1] == 0, "restart discards entries not yet persisted");
            queue.emplace(3, message{event::receive, false, incarnation});
            queue.emplace(7, message{event::receive, true, incarnation});
        }

        while (!queue.empty() && queue.begin()->first == tick) {
            const auto next = queue.begin()->second;
            queue.erase(queue.begin());
            switch (next.type) {
            case event::receive: {
                require(nodes[1].owns_follower_completion(2, 0),
                        "the follower accepts work for the current leader");
                nodes[1].cache_log_tail(1);
                const auto write = nodes[1].start_log_append(1, 1);
                require(write.has_value(), "an append dispatch carries a storage token");
                queue.emplace(tick + 2, message{event::flush, next.success, next.incarnation, write});
                break;
            }
            case event::flush:
                if (next.incarnation != incarnation)
                    break;
                if (next.success)
                    disk[1] = 1;
                require(nodes[1].finish_log_write(*next.write, next.success), "only the in-flight write completes");
                if (nodes[1].advance_follower_append({2, 0, 1, 0}) ==
                    raft::follower_append_result::accepted) {
                    queue.emplace(tick + 1, message{event::acknowledge, true, incarnation});
                    queue.emplace(tick + 1, message{event::acknowledge, true, incarnation});
                }
                break;
            case event::acknowledge:
                require(disk[1] == 1, "replication replies follow successful persistence");
                nodes[0].advance_replication(1, progress, raft::replication_reply::accepted, 1, 1, false, false);
                nodes[0].commit_replicated(1, 2, {3, 0}, {1 + static_cast<unsigned>(progress.matched()), 0});
                break;
            }
        }
        require(nodes[0].commit_index() == (tick == 10 ? 1 : 0),
                "the partitioned cluster commits only after the retried flush is acknowledged");
    }

    const auto ready = nodes[0].take_apply_ready(false);
    require(ready.entry && nodes[0].applied_index() == 0,
            "receiving Ready does not apply the committed entry");
    require(nodes[0].applied(*ready.entry, true) == raft::apply_result::advanced,
            "state-machine completion advances the committed entry once");
}

static void test_apply_ready()
{
    raft::core node;
    node.restore_log_tail(3);
    node.advance_commit(3);
    const auto first = node.take_apply_ready(true);
    require(first.entry && first.entry->index == 1 && !first.checkpoint,
            "the first Ready contains an entry with no applied prefix");
    require(node.applied(*first.entry, true) == raft::apply_result::advanced,
            "Advance makes the first entry eligible for checkpointing");

    const auto batch = node.take_apply_ready(true);
    require(batch.entry && batch.entry->index == 2 && batch.checkpoint && batch.checkpoint->index == 1,
            "Ready delivers the next entry and the preceding checkpoint together");
    const auto pending = node.take_apply_ready(true);
    require(!pending.entry && !pending.checkpoint, "Ready does not reissue in-flight work");
    require(node.applied(*batch.entry, true) == raft::apply_result::advanced,
            "entry apply can finish while its preceding checkpoint is pending");
    require(node.advance_checkpoint(*batch.checkpoint, true) && node.checkpoint_index() == 1,
            "checkpoint Advance covers only the issued prefix");
}

static void test_term_write_ready()
{
    raft::core node;
    node.observe_term(4);
    const auto old = node.take_term_write();
    require(old && old->term == 4 && !node.take_term_write(),
            "Ready emits only one observed term write while pending");

    node.observe_term(5);
    const auto recent = node.take_term_write();
    require(recent && recent->term == 5, "a newer term can supersede an in-flight write");
    node.advance_term_write(*old, true);
    require(!node.term_is_durable() && !node.take_term_write(),
            "an older completion neither confirms nor frees the newer write");
    node.advance_term_write(*recent, false);
    node.restore_vote(3);
    const auto retry = node.take_term_write();
    require(retry && retry->term == 5 && retry->vote == 3,
            "retry carries the current vote after an observed term write fails");
    node.advance_term_write(*retry, true);
    require(node.term_is_durable() && !node.take_term_write(),
            "Advance suppresses further writes once the current HardState is durable");
}

static void test_compacted_probe()
{
    raft::core leader;
    leader.restore_term(4);
    require(!leader.compacted_probe(3, 5, 9), "followers cannot issue a recovery probe");
    leader.enter_leadership(0);
    require(!leader.prepare_append(3, 11, std::nullopt), "the compacted term is unavailable");
    const auto probe = leader.compacted_probe(3, 5, 9);
    require(probe && *probe == 10, "compaction fallback probes only the durable tail");
    const auto header = leader.prepare_append(*probe, 11, 4);
    require(header && header->previous == 9 && header->previous_term == 4,
            "the probe still requires a verifiable previous entry");
    require(!leader.compacted_probe(6, 5, 9), "an unknown retained term is not compaction");
    leader.observe_term(5);
    require(!leader.compacted_probe(3, 5, 9), "an unstable term cannot issue a recovery probe");
}

static void test_snapshot_reload_plan()
{
    raft::core sender;
    sender.restore_term(4);
    sender.restore_log_tail(7);
    sender.advance_commit(7);
    sender.restore_applied(6);
    require(!sender.prepare_snapshot(3), "a follower cannot prepare a recovery snapshot");
    sender.enter_leadership(1);
    const auto snapshot = sender.prepare_snapshot(3);
    require(snapshot && snapshot->index == 6 && snapshot->snapshot_term == 3 &&
            snapshot->leader_term == 4, "the snapshot captures the applied prefix and leader term");
    require(!sender.prepare_snapshot(std::nullopt), "the snapshot boundary term must be known");
    require(sender.take_apply_ready(false).entry && !sender.prepare_snapshot(3),
            "a snapshot cannot race an in-flight state machine mutation");

    using raft::snapshot_marker;
    using raft::snapshot_reload;
    require(raft::core::plan_snapshot_reload(8, 3, snapshot_marker::receiving, 7, 1) ==
                snapshot_reload::request_snapshot,
            "partial object writes require retransmission after restart");
    require(raft::core::plan_snapshot_reload(8, 3, snapshot_marker::reset_pending, 7, 1) ==
                snapshot_reload::reset_log,
            "durable objects with an unfinished log reset can resume that reset");
    require(raft::core::plan_snapshot_reload(8, 3, snapshot_marker::complete, 7, 1) ==
                snapshot_reload::invalid,
            "a complete marker cannot coexist with the old log");
    require(raft::core::plan_snapshot_reload(8, 3, snapshot_marker::complete, 1, 0) ==
                snapshot_reload::restore_boundary &&
            raft::core::plan_snapshot_reload(8, 3, snapshot_marker::complete, 10, 9) ==
                snapshot_reload::restore_boundary,
            "a completed marker restores the boundary with an empty log or later entries");
    require(raft::core::plan_snapshot_reload(0, 3, snapshot_marker::receiving, 1, 0) ==
                snapshot_reload::invalid &&
            raft::core::plan_snapshot_reload(8, 3, static_cast<snapshot_marker>(7), 1, 0) ==
                snapshot_reload::invalid,
            "invalid index and phase fail recovery");
}

static void test_snapshot_transfer()
{
    raft::core sender;
    sender.restore_term(4);
    sender.enter_leadership(1);
    sender.restore_log_tail(7);
    sender.advance_commit(7);
    sender.restore_applied(6);

    const auto transfer = sender.begin_snapshot_transfer(2, 3);
    require(transfer && !sender.begin_snapshot_transfer(3, 3),
            "a snapshot owns the sender until it completes or is discarded");
    const auto generation = transfer->generation;
    const auto apply = sender.take_apply_ready(true);
    require(!apply.entry && !apply.checkpoint && !sender.snapshot_to_send(2, generation),
            "snapshot creation fences apply and cannot send before IO completion");
    require(sender.propose(true).status == raft::proposal_status::snapshot_in_progress,
            "protect membership while building a snapshot");
    require(!sender.snapshot_created(generation + 1) && sender.snapshot_created(generation),
            "only the matching successful completion publishes the snapshot");
    const auto boundary = sender.snapshot_to_send(2, generation);
    require(boundary && boundary->index == 6 && boundary->snapshot_term == 3 && boundary->leader_term == 4,
            "every chunk uses the captured applied boundary and leader term");

    raft::peer_progress progress;
    require(sender.acknowledge_snapshot(2, generation, 4, false, progress) && progress.matched() == 0,
            "an intermediate acknowledgement cannot confirm a durable match");
    require(!sender.acknowledge_snapshot(3, generation, 4, true, progress) &&
            !sender.acknowledge_snapshot(2, generation, 3, true, progress),
            "an acknowledgement from the wrong peer or term cannot finish the transfer");
    require(sender.acknowledge_snapshot(2, generation, 4, true, progress) &&
            progress.matched() == 6 && progress.next() == 7 &&
            !sender.acknowledge_snapshot(2, generation, 4, true, progress),
            "only the first final acknowledgement advances replication progress");

    const auto retry = sender.begin_snapshot_transfer(2, 3);
    require(retry && retry->generation != generation && sender.snapshot_created(retry->generation) &&
            !sender.acknowledge_snapshot(2, generation, 4, true, progress),
            "a delayed acknowledgement cannot complete the next transfer to the same peer");
    sender.follow();
    require(!sender.snapshot_to_send(2, retry->generation) &&
            !sender.acknowledge_snapshot(2, retry->generation, 4, true, progress),
            "a demoted leader cannot send or accept snapshot completions");
    sender.end_snapshot_transfer();
}

static void test_snapshot_restart_and_log_resume()
{
    raft::core leader;
    leader.restore_term(4);
    leader.enter_leadership(1);
    leader.restore_log_tail(7);
    require(leader.commit_replicated(7, 4, {3, 0}, {2, 0}),
            "the surviving majority commits while a replica is offline");
    leader.restore_applied(6);

    raft::peer_progress lagging;
    require(leader.plan_recovery(lagging, 7, 7, 1).source == raft::recovery_source::snapshot,
            "a returning replica cannot catch up from compacted entries");
    const auto initial = leader.begin_snapshot_transfer(3, 3);
    require(initial && leader.snapshot_created(initial->generation), "snapshot is ready to transfer");

    raft::core replica;
    replica.restore_term(4);
    replica.follow(1);
    replica.restore_log_tail(1);
    require(replica.plan_snapshot_chunk(6, 3, 4) == raft::snapshot_chunk::begin,
            "a compacted replica accepts the first snapshot chunk");
    replica.begin_snapshot_receive(6, 3);
    require(leader.acknowledge_snapshot(3, initial->generation, 4, false, lagging) &&
            lagging.matched() == 0 && replica.applied_index() == 0,
            "partial reception does not apply the boundary or advance peer match");

    replica = raft::core{};
    replica.restore_term(4);
    replica.follow(1);
    replica.restore_log_tail(1);
    require(raft::core::plan_snapshot_reload(6, 3, raft::snapshot_marker::receiving, 2, 1) ==
                raft::snapshot_reload::request_snapshot,
            "restart from a durable receiving marker requires retransmission");
    replica.begin_snapshot_receive(6, 3);
    leader.end_snapshot_transfer();
    const auto retry = leader.begin_snapshot_transfer(3, 3);
    require(retry && leader.snapshot_created(retry->generation) &&
            !leader.acknowledge_snapshot(3, initial->generation, 4, true, lagging),
            "an old transfer cannot confirm the retried one");
    require(replica.plan_snapshot_chunk(6, 3, 4) == raft::snapshot_chunk::resume &&
            replica.advance_follower_append({4, 1, 6, 7}) == raft::follower_append_result::stale_or_unstable,
            "retry the same snapshot but do not acknowledge AppendEntries before install");
    replica.restore_log_tail(6);
    replica.restore_snapshot_boundary(6, 3);
    require(leader.acknowledge_snapshot(3, retry->generation, 4, true, lagging) &&
            lagging.matched() == 6 && lagging.next() == 7,
            "final install acknowledgement resumes replication at the next index");

    const auto plan = leader.plan_recovery(lagging, 7, 7, 1, true);
    require(plan.source == raft::recovery_source::cache && plan.first == 7 && plan.count == 1,
            "the installed boundary permits regular log replication again");
    const auto append = leader.prepare_append(plan.first, leader.log().last(), 3);
    require(append && append->previous == 6 &&
            replica.match_entry(append->previous, replica.log().last(), 7,
                                replica.snapshot_term_at(append->previous), append->previous_term) ==
                raft::log_match::compatible,
            "the first post-snapshot append matches the restored boundary term");
    replica.cache_log_tail(7);
    const auto write = replica.start_log_append(7, 7);
    const raft::follower_append completion{append->term, 1, 7, append->committed};
    require(write && replica.advance_follower_append(completion) == raft::follower_append_result::stale_or_unstable,
            "post-snapshot replication obeys the same flush barrier");
    require(replica.finish_log_write(*write, true) &&
            replica.advance_follower_append(completion) == raft::follower_append_result::committed,
            "the durable suffix advances commit after snapshot recovery");
    const auto apply = replica.take_apply_ready(false);
    require(apply.entry && apply.entry->index == 7 &&
            replica.applied(*apply.entry, true) == raft::apply_result::advanced,
            "apply resumes after the installed snapshot without replaying its prefix");
}

static void test_replication_replies()
{
    using raft::replication_action;
    using raft::replication_reply;
    raft::core leader;
    leader.restore_term(4);
    leader.enter_leadership(1);
    leader.restore_log_tail(8);
    leader.advance_commit(8);
    leader.restore_applied(6);
    raft::peer_progress progress;
    const auto step = [&](replication_reply reply, raft_index_t first, raft_index_t index,
                          bool recovering = false, bool heartbeat = false) {
        return leader.advance_replication(2, progress, reply, first, index, recovering, heartbeat);
    };
    require(step(replication_reply::invalid_probe, 0, 100) == replication_action::retry && progress.next() == 9,
            "bound an invalid probe to the leader tail");
    require(step(replication_reply::conflict, 0, 3) == replication_action::retry && progress.next() == 4 &&
            progress.matched() == 0, "a conflict adjusts the probe but cannot confirm persistence");
    require(step(replication_reply::rejected, 3, 3) == replication_action::report_failure &&
            step(replication_reply::rejected, 5, 3) == replication_action::retry && progress.next() == 4,
            "a missing prefix needs recovery, not a terminal write failure");
    require(step(replication_reply::accepted, 4, 9) == replication_action::invalid && progress.next() == 4,
            "ignore an acknowledgement beyond the leader log");
    require(step(replication_reply::accepted, 4, 5) == replication_action::check_commit &&
            progress.matched() == 5 && progress.next() == 6, "normal replication can trigger commit evaluation");
    require(step(replication_reply::accepted, 4, 4, true) == replication_action::ignore && progress.next() == 6,
            "a delayed success cannot rewind the probe during recovery");
    require(step(replication_reply::accepted, 4, 5, true) == replication_action::retry,
            "a recovery probe at the current match can resume dispatch");
    require(step(replication_reply::accepted, 4, 5) == replication_action::ignore,
            "duplicate append responses do not trigger commit");
    require(step(replication_reply::accepted, 6, 5, false, true) == replication_action::retry &&
            progress.matched() == 5 && progress.next() == 6,
            "a reconnected peer confirming its old prefix must catch up without a new proposal");
    require(step(replication_reply::accepted, 6, 6, false, true) == replication_action::retry &&
            progress.matched() == 6 && progress.next() == 7, "heartbeat can resume a partial catch-up");
    require(step(replication_reply::accepted, 9, 8, false, true) == replication_action::ignore,
            "a caught-up heartbeat does not trigger commit directly");
    require(step(replication_reply::needs_snapshot, 0, 0) == replication_action::send_snapshot &&
            progress.matched() == 0, "partial installation invalidates the old durable match");
    require(leader.begin_snapshot_transfer(2, 4) &&
            step(replication_reply::accepted, 6, 8) == replication_action::ignore && progress.matched() == 0,
            "ordinary append responses cannot advance a peer undergoing snapshot installation");
}

static void test_follower_append_plan()
{
    using action = raft::follower_append_action;
    raft::core follower;
    follower.restore_log_tail(8);
    follower.cache_log_tail(9);
    follower.advance_commit(6);
    const auto local = [](raft_index_t index) -> std::optional<raft_term_t> {
        if (index < 5 || index > 9) return std::nullopt;
        return index <= 6 ? 2 : 3;
    };
    const auto plan = [&](raft_index_t previous, raft_term_t term,
                          std::initializer_list<raft_term_t> incoming) {
        return follower.plan_follower_append(previous, term, 5, static_cast<int>(incoming.size()),
                                             local, [&](int offset) { return incoming.begin()[offset]; });
    };
    require(plan(10, 3, {}).action == action::missing_prefix, "request must match a local prefix");
    require(plan(9, 3, {}).action == action::retry, "a cached prefix is not durable");
    const auto prefix_conflict = plan(7, 4, {4});
    require(prefix_conflict.action == action::truncate_and_reject && prefix_conflict.conflict_index == 7,
            "an uncommitted prefix conflict truncates but does not accept the request");
    const auto committed_conflict = plan(5, 2, {4});
    require(committed_conflict.action == action::committed_conflict && committed_conflict.conflict_index == 6,
            "an incoming entry cannot replace committed data");
    const auto suffix_conflict = plan(5, 2, {2, 4, 4});
    require(suffix_conflict.action == action::truncate_and_append && suffix_conflict.conflict_index == 7 &&
            suffix_conflict.append_offset == 1, "truncate only the uncommitted conflicting suffix");
    const auto compacted = plan(3, 1, {1, 2, 2, 3});
    require(compacted.action == action::append && compacted.append_offset == 4,
            "compacted and matching entries need no log write");
    const auto new_tail = plan(8, 3, {3, 4});
    require(new_tail.action == action::append && new_tail.append_offset == 1,
            "only the missing tail needs appending");
    const auto hole = follower.plan_follower_append(5, 2, 5, 1,
      [&](raft_index_t index) { return index == 6 ? std::nullopt : local(index); },
      [](int) { return 2; });
    require(hole.action == action::missing_retained && hole.conflict_index == 6,
            "a missing retained term is not a valid append point");
}

static void test_active_voter_configuration()
{
    raft::core leader;
    leader.restore_term(4);
    leader.enter_leadership(1);
    leader.set_voters({1, 2, 1, 3, 1}, {5, 4, 1, 4});
    leader.restore_log_tail(8);
    require(leader.is_voter(2) && leader.is_voter(4) && !leader.is_voter(6),
            "both voter sets are eligible, but a learner is not");
    require(!leader.has_voter_quorum([](raft_node_id_t voter) { return voter == 1 || voter == 4; }),
            "duplicate IDs cannot form an outgoing majority");
    require(leader.has_voter_quorum([](raft_node_id_t voter) { return voter == 1 || voter == 2 || voter == 4; }),
            "an overlapping voter counts once in each quorum");
    const auto old_majority = [](raft_node_id_t voter) -> raft_index_t { return voter <= 2 ? 8 : 0; };
    require(!leader.commit_configured(8, 4, old_majority), "outgoing majority alone cannot commit a joint entry");
    leader.set_voters({1, 4, 5}, {});
    require(!leader.is_voter(2) && !leader.commit_configured(8, 4, old_majority),
            "the final configuration discards outgoing-only voters");
    require(leader.commit_configured(8, 4, [](raft_node_id_t voter) -> raft_index_t {
        return voter == 1 || voter == 4 ? 8 : 0;
    }), "the active final quorum can commit a locally durable entry");
}

static void test_leader_batch_plan()
{
    using action = raft::leader_batch_action;
    raft::core leader;
    leader.restore_log_tail(7);
    leader.advance_commit(7);
    require(!leader.can_flush_proposals(), "a follower cannot flush leader proposals");
    leader.enter_leadership(1);
    require(leader.can_flush_proposals(), "a committed tail allows the next proposal batch");
    const auto plan = [&](raft_index_t cached, std::optional<bool> membership) {
        return leader.plan_leader_batch(cached, [&](raft_index_t first) {
            require(first == 8, "inspect the first unpublished entry");
            return membership;
        });
    };
    require(plan(7, {}).action == action::pull_proposals, "open a batch when the cache has no unpublished data");
    require(plan(10, {}).action == action::reject_cache_gap, "do not publish a batch with a missing first entry");
    const auto membership = plan(10, true);
    require(membership.action == action::membership && membership.first == 8 && membership.last == 8,
            "a membership entry gets its own durable batch");
    const auto replication = plan(10, false);
    require(replication.action == action::replicate && replication.first == 8 && replication.last == 10,
            "normal entries keep the full replication batch");
    leader.cache_log_tail(replication.last);
    require(!leader.can_flush_proposals(), "do not open another proposal batch before commit");
}

int main()
{
    test_partition_and_restart();
    test_apply_ready();
    test_log_write_generations();
    test_replication_with_delayed_storage();
    test_term_write_ready();
    test_snapshot_reload_plan();
    test_snapshot_transfer();
    test_snapshot_restart_and_log_resume();
    test_replication_replies();
    test_follower_append_plan();
    test_active_voter_configuration();
    test_leader_batch_plan();
    test_compacted_probe();
    test_reordered_joint_replication();
    raft::driver_work work;
    int drained = 0;
    work.begin();
    work.drain([&] { ++drained; });
    work.begin();
    work.finish();
    require(drained == 0, "do not drain while dependent driver work is pending");
    work.finish();
    require(drained == 1, "drain exactly once after the last completion");
    require(raft::core::retry_index(100, 8) == 9, "bound recovery to the leader tail");
    require(raft::core::retry_index(-1, 8) == 1, "reject a negative recovery start");
    require(!raft::core::lease_valid(10, 10, 9, 20, 5, false),
            "linearizable reads cannot use lease grace");
    require(raft::core::lease_valid(10, 10, 9, 20, 5, true),
            "leader maintenance can use lease grace");
    require(!raft::core::lease_valid(34, 10, 9, 20, 5, true),
            "initial lease grace expires at the timeout boundary");

    require(raft::core::recoverable_prefix(12, 3, 8) == 8,
            "durable uncommitted suffix is not replayed at restart");
    require(raft::core::recoverable_prefix(12, 3, std::nullopt) == 3,
            "compacted prefix is the only proof without an apply checkpoint");
    require(raft::core::recoverable_prefix(12, 3, 20) == 12,
            "applied checkpoint cannot extend past available history");
    require(!raft::core::recoverable_prefix(2, 3, std::nullopt),
            "reject an inconsistent compacted boundary");

    raft::core recovery;
    recovery.restore_log_tail(20);
    raft::peer_progress recovering_peer;
    const auto plan = [&](raft_index_t next, raft_index_t batch, bool has_prefix = true) {
        recovering_peer.probe_from(next);
        return recovery.plan_recovery(recovering_peer, 5, 15, batch, has_prefix);
    };
    const auto snapshot = plan(4, 10);
    require(snapshot.source == raft::recovery_source::snapshot, "use snapshot for compacted history");
    const auto at_boundary = plan(5, 10, false);
    require(at_boundary.source == raft::recovery_source::snapshot,
            "the first retained entry is unusable if its predecessor was compacted");
    const auto at_anchor = plan(5, 10);
    require(at_anchor.source == raft::recovery_source::disk,
            "a retained snapshot term permits sending the next entry");
    const auto disk = plan(13, 10);
    require(disk.source == raft::recovery_source::disk && disk.first == 13 && disk.count == 2,
            "disk recovery stops at the first cached entry");
    const auto cache = plan(15, 3);
    require(cache.source == raft::recovery_source::cache && cache.count == 3,
            "cached recovery preserves batch limits");
    const auto ahead = plan(99, 3);
    require(ahead.source == raft::recovery_source::none && ahead.first == 21,
            "recovery cannot read beyond the leader tail");
    require(recovering_peer.next() == 21 && !recovery.check_recovery(4, recovering_peer).finished,
            "probing beyond the tail is not an acknowledgement");
    recovery.restore_log_tail(250);
    recovery.advance_commit(220);
    require(recovery.begin_membership(), "start membership change for the recovering learner");
    recovery.start_learner_catch_up(raft::membership_change::plan({1, 2, 3}, {1, 2, 3, 4}));
    recovering_peer.record_durable(20);
    require(!recovery.check_recovery(4, recovering_peer).notify_learner,
            "a learner at the lag limit still needs to recover");
    recovering_peer.record_durable(21);
    const auto ready_learner = recovery.check_recovery(4, recovering_peer);
    require(ready_learner.notify_learner && !ready_learner.finished,
            "learner catch-up may finish before peer log recovery");
    require(!recovery.check_recovery(5, recovering_peer).notify_learner,
            "only a pending learner can finish catch-up");
    recovering_peer.record_durable(250);
    const auto recovered = recovery.check_recovery(4, recovering_peer);
    require(recovered.finished && recovered.notify_learner,
            "a durable tail acknowledgement finishes recovery and learner catch-up");
    require(recovery.learner_completed(4, true) == raft::membership_action::append_final &&
            !recovery.check_recovery(4, recovering_peer).notify_learner,
            "learner completion is not emitted again after the pending learner is consumed");

    using action = raft::membership_action;
    raft::core membership_core;
    require(membership_core.begin_membership() && !membership_core.begin_membership(), "only one membership proposal is active");
    membership_core.cancel_membership();
    require(membership_core.begin_membership(), "failed proposal admission releases the membership slot");
    const auto removal = raft::membership_change::plan({1, 2, 3}, {3, 1});
    require(removal.added.empty() && removal.removed == 1,
            "removing a voter does not create a learner");
    membership_core.start_learner_catch_up(raft::membership_change::plan({1, 2, 3}, {4, 1, 3, 2}));
    require(membership_core.learner_completed(5, true) == action::ignore && membership_core.awaiting_learner(4),
            "non-learners cannot advance the catch-up phase");
    require(!raft::membership_change::learner_is_close(20, 220) &&
            raft::membership_change::learner_is_close(21, 220), "learner catch-up lag boundary");
    require(membership_core.learner_completed(4, true) == action::append_final,
            "a single addition does not need a joint entry");
    require(membership_core.learner_completed(4, true) == action::ignore,
            "a repeated learner completion cannot propose a second configuration");
    membership_core.cancel_membership();
    require(membership_core.begin_membership(), "a reset clears learner state");
    membership_core.start_learner_catch_up(raft::membership_change::plan({1, 2, 3}, {4, 1, 2}));
    require(membership_core.learner_completed(4, true) == action::append_joint,
            "a replacement must enter the joint phase");
    membership_core.cancel_membership();
    require(membership_core.begin_membership(), "start a two-learner change");
    membership_core.start_learner_catch_up(raft::membership_change::plan({1, 2, 3}, {5, 4, 1, 2, 3}));
    require(membership_core.learner_completed(5, true) == action::wait &&
            membership_core.learner_completed(4, true) == action::append_joint,
            "multiple additions remain joint after the first learner finishes");
    membership_core.cancel_membership();
    membership_core.restore_term(5);
    membership_core.enter_leadership(1);
    membership_core.restore_log_tail(8);
    membership_core.configuration_appended(8, true);
    require(!membership_core.begin_membership(), "a recovered joint entry blocks competing changes");
    require(!membership_core.commit_replicated(8, 4, {3, 3}, {2, 2}) &&
            membership_core.membership_at_commit() == action::ignore,
            "a new leader cannot finish an old-term joint entry from its acknowledgements");
    membership_core.cache_log_tail(9);
    const auto barrier = membership_core.start_log_append(9, 9);
    require(barrier && !membership_core.commit_replicated(9, 5, {3, 3}, {2, 2}),
            "a joint quorum cannot commit an unstable leader barrier");
    require(membership_core.finish_log_write(*barrier, true) &&
            !membership_core.commit_replicated(9, 5, {3, 3}, {2, 1}),
            "a durable leader barrier still needs both voter majorities");
    require(membership_core.commit_replicated(9, 5, {3, 3}, {2, 2}) &&
            membership_core.membership_at_commit() == action::append_final,
            "committing the leader barrier resumes the joint transition");
    membership_core.final_configuration_queued();
    require(membership_core.membership_at_commit() == action::ignore && !membership_core.begin_membership(),
            "a queued final entry cannot complete or produce a second proposal");
    membership_core.configuration_appended(10, false);
    require(membership_core.membership_at_commit() == action::ignore,
            "the joint commit does not cover the final entry");
    membership_core.cache_log_tail(10);
    const auto final = membership_core.start_log_append(10, 10);
    require(final && !membership_core.commit_replicated(10, 5, {3, 0}, {2, 0}),
            "even a leader excluded from the final quorum must wait for its own disk");
    require(membership_core.finish_log_write(*final, true) &&
            membership_core.commit_replicated(10, 5, {3, 0}, {2, 0}) &&
            membership_core.membership_at_commit() == action::finish,
            "only the durable new quorum is needed to commit the final entry");

    std::optional<raft::transfer_peer> target;
    raft::core::consider_transfer_peer(target, {1, 9, false}, 1, 8);
    raft::core::consider_transfer_peer(target, {2, 7, false}, 1, 8);
    raft::core::consider_transfer_peer(target, {3, 9, true}, 1, 8);
    require(!target, "exclude self, lagging and recovering peers");
    raft::core::consider_transfer_peer(target, {4, 8, false}, 1, 8);
    raft::core::consider_transfer_peer(target, {5, 9, false}, 1, 8);
    require(target && target->node == 5, "prefer the peer with the highest match index");
    raft::core::consider_transfer_peer(target, {2, 9, false}, 1, 8);
    require(target->node == 2, "break ties deterministically");

    raft::core transfer;
    transfer.restore_term(4);
    transfer.follow(1);
    require(transfer.accepts_transfer(1, 4), "accept transfer from the current leader");
    require(!transfer.accepts_transfer(1, 3), "ignore delayed transfer from an old term");
    require(!transfer.accepts_transfer(2, 4), "ignore transfer from another peer");
    transfer.begin_prevote(2);
    require(!transfer.accepts_transfer(1, 4), "ignore repeated transfer after campaigning");

    require(!raft::core::can_acknowledge_prefix(8, 7),
            "an empty append cannot acknowledge an unstable prefix");
    require(raft::core::can_acknowledge_prefix(8, 8),
            "acknowledge the same prefix once the flush completes");

    raft::core hard_state;
    hard_state.restore_term(3);
    require(hard_state.term_is_durable(), "recovered hard state is already durable");
    hard_state.observe_term(4);
    require(!hard_state.term_is_durable(), "observing a term cannot authorize a lease");
    hard_state.observe_term(5);
    hard_state.advance_hard_state({4, hard_state.vote()}, true);
    require(!hard_state.term_is_durable(), "an older flush cannot authorize the new term");
    hard_state.advance_hard_state({5, hard_state.vote()}, true);
    require(hard_state.term_is_durable(), "current term can grant a lease after persistence");

    raft::core snapshot_node;
    snapshot_node.restore_snapshot_boundary(8, 3);
    require(snapshot_node.commit_index() == 8 && snapshot_node.applied_index() == 8,
            "installed snapshot establishes the applied and committed prefix");
    require(snapshot_node.snapshot_term_at(8) == 3 && !snapshot_node.snapshot_term_at(7),
            "preserve the exact snapshot index and term for log matching");

    raft::core inbound;
    inbound.restore_term(4);
    require(inbound.check_append_term(3) == raft::append_term_action::reject,
            "reject stale leader traffic");
    inbound.begin_prevote(1);
    require(inbound.check_append_term(4) == raft::append_term_action::follow,
            "a current-term leader ends candidacy");
    inbound.enter_leadership(1);
    require(inbound.check_append_term(4) == raft::append_term_action::reject,
            "reject conflicting leadership in the same term");
    require(inbound.check_append_term(5) == raft::append_term_action::advance_term,
            "observe a legitimately newer leader term");
    require(!inbound.should_advance_vote_term(5, true) &&
             inbound.should_advance_vote_term(5, false),
            "only formal vote requests can change the local term");

    raft::core follower;
    follower.restore_term(4);
    follower.follow(1);
    require(follower.owns_follower_completion(4, 1), "the matching follower operation can complete");
    follower.observe_term(5);
    follower.follow(2);
    require(!follower.owns_follower_completion(4, 1), "an old leader completion cannot commit");
    require(!follower.owns_follower_completion(5, 1), "a different sender cannot complete");

    raft::peer_progress progress;
    progress.probe_from(-1);
    require(progress.next() == 1, "probe index cannot precede the first log index");
    progress.record_durable(9);
    progress.record_durable(7);
    require(progress.matched() == 9, "late success cannot rewind durable progress");
    progress.reset_match(0);
    require(progress.matched() == 0, "a new leader starts with fresh progress");

    require(raft::core::confirms_request(9, 7, 2), "acknowledge exactly the sent append range");
    require(!raft::core::confirms_request(10, 7, 2), "do not confirm unsent entries");
    require(!raft::core::confirms_request(8, 7, 0), "heartbeats cannot acknowledge new entries");

    raft::core vote_guard;
    vote_guard.follow(1);
    require(vote_guard.vote_protected(2, 9, 50, 10, true),
            "a live lease protects the known leader against another candidate");
    require(!vote_guard.vote_protected(2, 10, 50, 10, true),
            "the lease expires at the election boundary");
    vote_guard.follow(-1);
    require(vote_guard.vote_protected(2, 50, 9, 10, false),
            "restart preserves the possible lease protection window");
    require(!vote_guard.vote_protected(2, 50, 9, 10, true),
            "new replicas have no previous lease to protect");

    raft::core reader;
    reader.restore_term(3);
    reader.enter_leadership(1);
    require(!reader.can_serve_lease_read(), "leadership alone cannot authorize a lease read");
    reader.restore_log_tail(2);
    reader.advance_commit(1);
    require(!reader.can_serve_lease_read(), "wait for the current-term barrier to apply");
    require(reader.applied(*reader.begin_apply(), true) == raft::apply_result::advanced && reader.can_serve_lease_read(), "applied barrier unlocks reads");
    reader.advance_commit(2);
    require(!reader.can_serve_lease_read(), "do not serve lease reads from a lagging state machine");
    require(reader.applied(*reader.begin_apply(), true) == raft::apply_result::advanced && reader.can_serve_lease_read(), "reads resume after apply catches up");
    reader.follow();
    reader.enter_leadership(1);
    require(!reader.can_serve_lease_read(), "the previous leadership barrier cannot be reused");

    raft::core replication;
    replication.restore_term(4);
    replication.enter_leadership(1);
    replication.restore_log_tail(7);
    replication.cache_log_tail(8);
    const auto leader_write = replication.start_log_append(8, 8);
    require(leader_write.has_value(), "leader dispatches the unstably published suffix");
    require(!replication.commit_replicated(8, 4, {3, 0}, {2, 0}),
            "a peer majority cannot skip the local flush");
    require(replication.finish_log_write(*leader_write, true), "local flush stabilizes the suffix");
    require(replication.commit_replicated(8, 4, {3, 0}, {2, 0}) &&
            replication.commit_index() == 8, "a durable current-term quorum advances commit");
    require(!replication.commit_replicated(8, 4, {3, 0}, {3, 0}),
            "duplicate acknowledgements cannot advance commit again");

    raft::core follower_append;
    follower_append.restore_term(4);
    follower_append.follow(1);
    follower_append.restore_log_tail(7);
    follower_append.cache_log_tail(8);
    const auto follower_write = follower_append.start_log_append(8, 8);
    require(follower_write.has_value(), "follower dispatches a write for the missing suffix");
    require(follower_append.advance_follower_append({4, 1, 8, 6}) ==
                raft::follower_append_result::stale_or_unstable,
            "append Advance rejects a partially durable batch");
    require(follower_append.finish_log_write(*follower_write, true), "the persisted prefix can now be acknowledged");
    require(follower_append.advance_follower_append({4, 2, 8, 6}) ==
                raft::follower_append_result::stale_or_unstable,
            "append Advance rejects a stale sender even when its batch became durable");
    require(follower_append.advance_follower_append({4, 1, 8, 6}) ==
                raft::follower_append_result::committed && follower_append.commit_index() == 6,
            "append Advance reports a durable acknowledgement and its commit progress");
    require(follower_append.advance_follower_append({4, 1, 8, 6}) ==
                raft::follower_append_result::accepted,
            "a duplicate matched prefix may be acknowledged without advancing commit again");

    raft::core follower_commit;
    follower_commit.restore_term(4);
    follower_commit.restore_log_tail(7);
    require(!follower_commit.commit_from_leader(10, 8),
            "a follower cannot apply an unflushed matched prefix");
    require(!follower_commit.commit_from_leader(6, 8) && follower_commit.commit_index() == 0,
            "a lower commit hint cannot bypass durability of the matched prefix");
    follower_commit.restore_log_tail(9);
    require(follower_commit.commit_from_leader(10, 8) &&
            follower_commit.commit_index() == 8, "bound leader commit by the matched prefix");
    require(!follower_commit.commit_from_leader(6, 8), "leader hints cannot rewind commit");
    follower_commit.observe_term(5);
    require(!follower_commit.commit_from_leader(9, 9),
            "the follower must persist the new term before advancing commit");

    raft::core proposer;
    proposer.restore_term(4);
    require(proposer.propose(false).status == raft::proposal_status::not_leader,
            "a follower cannot accept proposals");
    proposer.enter_leadership(1);
    const auto proposal = proposer.propose(false);
    require(proposal.status == raft::proposal_status::accept && proposal.term == 4,
            "normal data proposals keep the active leader term");
    proposer.observe_term(5);
    require(proposer.propose(false).status == raft::proposal_status::not_leader,
            "an undurable term cannot accept proposals");

    raft::core sender;
    sender.restore_term(4);
    require(!sender.prepare_append(2, 2, 4), "a follower cannot prepare replication");
    require(!sender.heartbeat_due(10, 5, 5, false), "followers do not produce heartbeats");
    sender.enter_leadership(1);
    require(sender.heartbeat_due(10, 5, 5, false) && !sender.heartbeat_due(9, 5, 5, false) &&
            !sender.heartbeat_due(10, 5, 5, true) && !sender.heartbeat_due(4, 5, 5, false),
            "logical heartbeat deadlines respect in-flight replication and a backward clock");
    const auto header = sender.prepare_append(3, 2, 4);
    require(header && header->term == 4 && header->previous == 2 &&
            header->previous_term == 4 && header->committed == 0, "prepare a shared heartbeat header");
    require(!sender.prepare_append(3, 2, std::nullopt), "compacted prefix needs recovery");

    raft::core campaign;
    campaign.restore_term(4);
    campaign.begin_prevote(1);
    const auto pre_vote = campaign.prepare_vote(5, 3);
    require(pre_vote && pre_vote->prevote && pre_vote->term == 4 &&
            pre_vote->last_index == 5 && pre_vote->last_term == 3, "generate pre-vote metadata");
    const auto self_vote = campaign.begin_election(1);
    require(!campaign.prepare_vote(5, 3), "formal vote waits for the persisted self-vote");
    campaign.election_persisted(self_vote, campaign.campaign_generation(), true);
    require(campaign.prepare_vote(5, 3) && !campaign.prepare_vote(5, 3)->prevote,
            "generate formal vote after persistence");
    require(!campaign.prepare_vote(5, std::nullopt), "missing local log term cannot be advertised");

    raft::core ballot;
    ballot.set_voters({1, 2, 3}, {});
    ballot.restore_term(5);
    ballot.begin_prevote(1);
    const auto previous_campaign = ballot.campaign_generation();
    require(ballot.owns_vote_reply(5, true, previous_campaign), "accept the active pre-vote reply");
    require(!ballot.record_campaign_vote(4) && ballot.record_campaign_vote(2) && !ballot.record_campaign_vote(2),
            "record each voter once per campaign");
    require(ballot.count_campaign_votes() == raft::vote_action::start_formal_election,
            "the self-vote and one reply form a majority");
    ballot.begin_prevote(1);
    require(!ballot.owns_vote_reply(5, true, previous_campaign),
            "ignore delayed votes from a same-term pre-vote retry");
    require(ballot.count_campaign_votes() == raft::vote_action::wait,
            "retry does not inherit a vote from the previous campaign");
    require(!ballot.owns_vote_reply(5, false, ballot.campaign_generation()),
            "a formal vote does not belong to a pre-vote campaign");

    raft::core receiver;
    receiver.restore_term(3);
    receiver.begin_election(1);
    require(receiver.receive_vote_reply(4, false, true) == raft::vote_reply_action::ignore,
            "do not count a reply before local election persistence");
    require(receiver.receive_vote_reply(5, false, false) == raft::vote_reply_action::advance_term,
            "a newer term must be observed even in a rejected response");
    receiver.election_persisted({4, receiver.vote()}, receiver.campaign_generation(), true);
    require(receiver.receive_vote_reply(4, false, true) == raft::vote_reply_action::count,
            "count a granted vote for the durable campaign");
    require(receiver.receive_vote_reply(4, true, true) == raft::vote_reply_action::ignore,
            "a pre-vote reply cannot count as a formal vote");

    raft::core snapshot_receiver;
    snapshot_receiver.restore_term(5);
    snapshot_receiver.restore_log_tail(3);
    snapshot_receiver.advance_commit(2);
    const auto before_snapshot = snapshot_receiver.take_apply_ready(false);
    require(before_snapshot.entry &&
            snapshot_receiver.applied(*before_snapshot.entry, true) == raft::apply_result::advanced,
            "set up an applied prefix and a second entry awaiting apply");
    snapshot_receiver.begin_snapshot_receive(8, 4);
    const auto fenced = snapshot_receiver.take_apply_ready(true);
    require(snapshot_receiver.snapshot_recovery_required() &&
            !fenced.entry && !fenced.checkpoint &&
            !snapshot_receiver.commit_from_leader(3, 3) &&
            !snapshot_receiver.grant_vote(1, {5, 1, 5, false}, 1, 5) &&
            snapshot_receiver.tick(10, 10, true, false) == raft::tick_action::none,
            "partial snapshot data blocks commit, apply, checkpoints, voting, and elections");
    require(snapshot_receiver.plan_snapshot_chunk(8, 4, 5) == raft::snapshot_chunk::resume,
            "a retried chunk can reuse the durable receiving marker");
    require(snapshot_receiver.plan_snapshot_chunk(7, 4, 5) == raft::snapshot_chunk::reject,
            "an older snapshot cannot overwrite newer received objects");
    require(snapshot_receiver.plan_snapshot_chunk(8, 3, 5) == raft::snapshot_chunk::reject,
            "two terms at one snapshot index cannot be mixed");
    require(snapshot_receiver.plan_snapshot_chunk(9, 5, 5) == raft::snapshot_chunk::begin,
            "a newer boundary requires a new receiving marker");

    snapshot_receiver.restore_snapshot_boundary(8, 4);
    require(!snapshot_receiver.snapshot_recovery_required(),
            "successfully restoring the snapshot boundary removes the fence");

    raft::core election;
    election.set_voters({1, 2, 3}, {1, 4, 5});
    require(election.tick(9, 10, true, false) == raft::tick_action::none,
            "wait until the election timeout");
    require(election.tick(10, 10, false, false) == raft::tick_action::none,
            "do not campaign during snapshot IO");
    require(election.tick(10, 10, true, false) == raft::tick_action::start_prevote,
            "begin pre-vote exactly at the logical timeout");
    election.begin_prevote(1);
    require(election.record_campaign_vote(2), "capture the pre-vote from the outgoing quorum");
    require(election.count_campaign_votes() == raft::vote_action::wait,
            "pre-vote needs both majorities during a joint configuration");
    require(election.record_campaign_vote(4) &&
            election.count_campaign_votes() == raft::vote_action::start_formal_election,
            "pre-vote quorum starts a formal election");
    election.restore_term(3);
    const auto formal_ballot = election.begin_election(1);
    require(formal_ballot.term == 4 && formal_ballot.vote == 1 && !election.term_is_durable(),
            "formal campaign publishes a new term and selected self-vote together");
    require(!election.can_count_votes(), "formal votes cannot win before local persistence");
    require(!election.record_campaign_vote(2), "do not record votes before the local ballot persists");
    require(election.election_persisted({4, election.vote()}, election.campaign_generation() - 1, true) ==
                raft::election_action::ignore,
            "ignore persistence from an earlier same-term campaign");
    require(election.election_persisted({3, election.vote()}, election.campaign_generation(), true) == raft::election_action::ignore,
            "ignore completion for an older campaign");
    require(election.election_persisted({4, election.vote()}, election.campaign_generation(), false) == raft::election_action::step_down,
            "failed persistence ends the campaign");
    require(!election.can_count_votes(), "failure never unlocks vote counting");
    require(election.election_persisted({4, election.vote()}, election.campaign_generation(), true) == raft::election_action::request_votes,
            "persisted hard state unlocks formal vote requests");
    require(election.record_campaign_vote(2) &&
            election.count_campaign_votes() == raft::vote_action::wait,
            "formal election needs both majorities");
    require(election.record_campaign_vote(4) &&
            election.count_campaign_votes() == raft::vote_action::become_leader,
            "durable formal election with joint quorum wins");
    require(election.election_persisted({4, election.vote()}, election.campaign_generation(), true) == raft::election_action::ignore,
            "duplicate completion does not resend vote requests");

    raft::core node;
    require(node.role() == RAFT_STATE_FOLLOWER && node.leader() == -1, "initial role");
    require(node.begin_prevote(1), "enter candidacy");
    require(node.prevote(), "record the pre-vote phase");
    node.begin_election(1);
    require(node.enter_leadership(1) && node.leader() == 1, "record local leadership");
    require(!node.enter_leadership(1), "ignore repeated role transition");
    require(node.tick(100, 10, true, true) == raft::tick_action::none,
            "a leader with quorum does not campaign");
    require(node.tick(0, 10, true, false) == raft::tick_action::step_down,
            "revoke leadership on loss of lease quorum");
    node.restore_term(4);
    require(node.owns_leader_completion(4), "accept completion for the active leader");
    require(node.check_append_reply(5, true) == raft::append_reply_action::advance_term,
            "a newer term takes precedence even in a replica error");
    require(node.check_append_reply(3, true) == raft::append_reply_action::ignore,
            "an old replica error cannot affect current proposals");
    require(node.check_append_reply(0, true) == raft::append_reply_action::accept &&
            node.check_append_reply(0, false) == raft::append_reply_action::ignore,
            "only an admissible service error may omit the replica term");
    require(!node.owns_leader_completion(3), "reject completion from an older leader term");
    node.restore_vote(2);
    require(!node.can_vote(3, 2, false), "reject stale terms");
    require(!node.can_vote(4, 3, false), "reject a second candidate");
    require(node.can_vote(4, 2, false), "accept a repeated vote for the same candidate");
    require(node.can_vote(5, 3, true) && node.vote() == 2,
            "pre-vote leaves the durable vote unchanged");

    raft::core durable_vote;
    durable_vote.observe_term(5);
    durable_vote.restore_vote(2);
    const auto pending_vote = durable_vote.current_hard_state();
    require(!durable_vote.advance_hard_state(pending_vote, false) && !durable_vote.term_is_durable(),
            "a failed vote flush does not make the new term durable");
    require(!durable_vote.advance_hard_state({5, 3}, true),
            "a completion for a different vote cannot authorize the reply");
    require(durable_vote.advance_hard_state(pending_vote, true) && durable_vote.term_is_durable(),
            "the current term and vote become durable together");
    durable_vote.observe_term(6);
    require(durable_vote.vote() == -1 && !durable_vote.observe_term(5),
            "observing a newer term atomically clears the prior vote and ignores a stale term");
    require(!durable_vote.advance_hard_state(pending_vote, true) && !durable_vote.term_is_durable(),
            "a delayed vote completion cannot make a later term durable");

    require(!node.grant_vote(2, {4, 9, 4, false}, 7, std::nullopt),
            "a missing local tail term cannot authorize a formal vote");
    require(node.grant_vote(2, {4, 9, 4, false}, 7, 4),
            "a known local tail permits an eligible up-to-date candidate");
    require(!raft::core::log_is_up_to_date(4, 6, 3, 9), "prefer the newer log term");
    require(!raft::core::log_is_up_to_date(4, 6, 4, 5), "reject a shorter log in the same term");
    require(raft::core::log_is_up_to_date(4, 6, 5, 1), "accept a newer log term");

    require(!node.can_commit(7, 3, true, {3, 0}, {3, 0}), "no direct commit of old terms");
    require(!node.can_commit(7, 4, false, {3, 0}, {2, 0}), "wait for local persistence");
    require(!node.can_commit(7, 4, true, {3, 0}, {1, 0}), "require a majority");
    require(!node.can_commit(7, 4, true, {3, 3}, {2, 1}), "require both joint majorities");
    require(node.can_commit(7, 4, true, {3, 3}, {2, 2}), "accept both joint majorities");
    require(!node.can_accept_commit(7, 8, false), "follower must not commit after failed append");
    require(!node.can_accept_commit(9, 8, true), "follower cannot commit beyond local log");
    require(node.can_accept_commit(7, 8, true), "follower accepts a durable commit");
    node.restore_log_tail(8);
    node.advance_commit(7);
    require(node.match_entry(9, 8, 1, std::nullopt, 4) == raft::log_match::missing_tail,
            "distinguish an absent tail from compacted history");
    require(node.match_entry(6, 8, 7, std::nullopt, 4) == raft::log_match::compacted,
            "a missing term below the retention floor can belong to the committed prefix");
    require(node.match_entry(7, 8, 7, std::nullopt, 4) == raft::log_match::missing_retained,
            "a hole in retained history cannot match an incoming entry");
    require(node.match_entry(7, 8, 1, 3, 4) == raft::log_match::committed_conflict,
            "reject conflicts with committed entries");
    require(node.match_entry(8, 8, 1, 3, 4) == raft::log_match::truncate,
            "permit replacing an uncommitted suffix");
    require(node.match_entry(8, 8, 1, 4, 4) == raft::log_match::compatible,
            "accept the same entry term");
    const auto apply = *node.begin_apply();
    require(!node.begin_apply(), "only one apply task can own the next index");
    require(node.applied({2, apply.generation}, true) == raft::apply_result::stale, "apply must complete in order");
    require(node.applied(apply, false) == raft::apply_result::failed, "failed apply leaves the index unchanged");
    const auto retry = *node.begin_apply();
    require(node.applied(apply, true) == raft::apply_result::stale && node.apply_pending(), "ignore a delayed completion from the previous attempt");
    require(node.applied(retry, true) == raft::apply_result::advanced && node.applied_index() == 1, "successful apply advances once");
    require(node.applied(retry, true) == raft::apply_result::stale, "ignore duplicate apply completion");
    const auto checkpoint = *node.begin_checkpoint();
    require(!node.begin_checkpoint(), "only one checkpoint may be in flight");
    require(!node.advance_checkpoint(checkpoint, false) && node.checkpoint_index() == 0,
            "failed checkpoint must not permit log trim");
    const auto checkpoint_retry = *node.begin_checkpoint();
    require(!node.advance_checkpoint(checkpoint, true), "an old checkpoint completion is stale");
    require(node.advance_checkpoint(checkpoint_retry, true) && node.checkpoint_index() == 1,
            "successful checkpoint makes its applied prefix eligible for trim");
    node.restore_applied(7);
    require(!node.begin_apply(), "do not apply beyond committed entries");
    require(!node.accepts_snapshot(6, 4), "reject a snapshot older than commit");
    require(!node.accepts_snapshot(8, 3), "reject a snapshot from an obsolete leader");
    require(node.accepts_snapshot(8, 4), "accept a snapshot ahead of commit");
    require(node.commit_index() == 7, "record the advanced commit index");
    require(!node.can_commit(7, 4, true, {3, 0}, {3, 0}), "ignore duplicate commit");
}
