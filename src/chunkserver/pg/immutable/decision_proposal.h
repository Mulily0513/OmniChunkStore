#pragma once

#include "decision_entry.h"
#include "decision_store.h"
#include "pg/mutable/raftgroup/raft.h"

namespace immutable {

inline void submit_decision_metadata(raft_server_t& raft, std::string metadata,
                                     std::function<void(int)> done) {
    if (const auto rc = raft_state_to_errno(raft.raft_get_op_state()); rc) return done(rc);

    struct proposal_complete final : utils::context {
        explicit proposal_complete(std::function<void(int)> callback) : done(std::move(callback)) {}
        void finish(int rc) override { done(rc); }
        std::function<void(int)> done;
    };
    auto entry = std::make_shared<raft::entry>();
    entry->metadata = std::move(metadata);
    raft.raft_write_entry(std::move(entry), new proposal_complete(std::move(done)));
}

inline void submit_decision(raft_server_t& raft, const decision_command& command,
                            std::function<void(int)> done) {
    auto encoded = encode_decision(command);
    if (!encoded) return done(-EINVAL);
    submit_decision_metadata(raft, std::move(*encoded), std::move(done));
}

inline void import_migration_records(std::shared_ptr<raft_server_t> raft,
    std::shared_ptr<const decision_store> store, uint64_t epoch, uint64_t fence_revision,
    decision_store::migration_records records, decision_store::migration_digest expected,
    std::function<void(int)> done) {
    if (store->migration_content_digest(fence_revision, records) != expected)
        return done(-EINVAL);
    const auto term = raft->raft_get_current_term();
    if (!raft->owns_leader_completion(term)) return done(err::PG_NOT_LEADER);
    if (const auto rc = store->check_migration_records(epoch, records)) return done(rc);
    struct pending_import : std::enable_shared_from_this<pending_import> {
        std::shared_ptr<raft_server_t> raft;
        std::shared_ptr<const decision_store> store;
        uint64_t epoch{}, fence_revision{};
        raft_term_t term{};
        decision_store::migration_records records;
        decision_store::migration_digest expected;
        std::function<void(int)> done;
        size_t position{};

        void advance(int rc) {
            if (rc) return done(rc);
            if (!raft->owns_leader_completion(term)) return done(err::PG_NOT_LEADER);
            if (position == records.size()) {
                return submit_decision_metadata(*raft, decision_store::migration_seal(fence_revision, expected),
                  [self = shared_from_this()](int result) {
                      if (result) return self->done(result);
                      if (!self->raft->owns_leader_completion(self->term)) return self->done(err::PG_NOT_LEADER);
                      self->done(self->store->has_durable_migration_seal(self->fence_revision, self->expected) ? 0 : -EIO);
                  });
            }
            const auto& [object, value] = records[position++];
            decision_command command{decision_operation::import_record, epoch, object};
            command.imported_record = value;
            submit_decision(*raft, command, [self = shared_from_this()](int result) { self->advance(result); });
        }
    };
    auto state = std::make_shared<pending_import>();
    state->raft = std::move(raft);
    state->store = std::move(store);
    state->epoch = epoch;
    state->fence_revision = fence_revision;
    state->term = term;
    state->records = std::move(records);
    state->expected = expected;
    state->done = std::move(done);
    state->advance(0);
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
