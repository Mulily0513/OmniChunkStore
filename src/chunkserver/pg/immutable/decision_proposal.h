#pragma once

#include "decision_entry.h"
#include "pg/mutable/raftgroup/raft.h"

namespace immutable {

inline void submit_decision(raft_server_t& raft, const decision_command& command,
                            std::function<void(int)> done) {
    auto encoded = encode_decision(command);
    if (!encoded) return done(-EINVAL);
    if (const auto rc = raft_state_to_errno(raft.raft_get_op_state()); rc) return done(rc);

    struct proposal_complete final : utils::context {
        explicit proposal_complete(std::function<void(int)> callback) : done(std::move(callback)) {}
        void finish(int rc) override { done(rc); }
        std::function<void(int)> done;
    };
    auto entry = std::make_shared<raft::entry>();
    entry->metadata = std::move(*encoded);
    raft.raft_write_entry(std::move(entry), new proposal_complete(std::move(done)));
}

template <typename Verify>
void commit_verified(std::shared_ptr<raft_server_t> raft, uint64_t epoch, std::string object,
                     decision_identity identity, std::vector<int32_t> members, size_t minimum, Verify&& verify,
                     std::function<void(int)> done) {
    if (minimum == 0 || minimum > members.size()) return done(-EINVAL);
    if (const auto rc = raft_state_to_errno(raft->raft_get_op_state()); rc) return done(rc);
    const auto term = raft->raft_get_current_term();
    if (!raft->owns_leader_completion(term)) return done(err::PG_NOT_LEADER);
    struct verification {
        std::shared_ptr<raft_server_t> raft;
        raft_term_t term;
        uint64_t epoch;
        std::string object;
        decision_identity identity;
        std::vector<int32_t> members;
        std::function<void(int)> done;
        size_t pending;
        size_t minimum;
        std::vector<int32_t> verified;
        int fatal_error{};
        int error{};
    };
    const auto count = members.size();
    auto state = std::make_shared<verification>(verification{
      std::move(raft), term, epoch, std::move(object), identity, std::move(members), std::move(done), count, minimum});
    for (const auto member : state->members) {
        verify(member, [state, member](int rc) {
            if (!rc) state->verified.push_back(member);
            if (rc && !state->error) state->error = rc;
            if ((rc == -EEXIST || rc == -ESTALE || rc == -EINVAL) && !state->fatal_error)
                state->fatal_error = rc;
            if (--state->pending) return;
            if (state->fatal_error) return state->done(state->fatal_error);
            if (state->verified.size() < state->minimum) return state->done(state->error);
            if (!state->raft->owns_leader_completion(state->term)) return state->done(err::PG_NOT_LEADER);
            decision_command command{decision_operation::commit, state->epoch, state->object, state->identity};
            command.verified = state->verified;
            submit_decision(*state->raft, command, std::move(state->done));
        });
    }
}

}
