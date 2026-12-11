#include "../pg/immutable/decision_entry.h"

#include <cstdlib>

static void require(bool condition) {
    if (!condition) std::abort();
}

int main() {
    immutable::decision record(7);
    immutable::decision_identity winner{{1}, 41}, loser{{2}, 41};
    const std::array<int32_t, 3> members{1, 2, 3};
    const std::array<int32_t, 2> receipts{1, 2}, duplicate{1, 1}, foreign{1, 4};
    require(record.reserve(6, winner) == -ESTALE);
    require(record.commit(7, winner, members, receipts, 2) == -ENOENT);
    require(record.reserve(7, winner) == 0);
    require(record.reserve(7, loser) == -EEXIST);
    require(record.commit(7, winner, members, duplicate, 2) == -EINVAL);
    require(record.commit(7, winner, members, foreign, 2) == -EINVAL);
    require(record.commit(7, winner, members, receipts, 3) == -EAGAIN);
    require(record.status() == immutable::decision::state::reserved);
    require(record.commit(7, winner, members, receipts, 2) == 0);
    require(record.commit(7, loser, members, receipts, 2) == -EEXIST);
    require(record.commit(7, winner, members, receipts, 2) == 0);
    require(record.acknowledge_delete(7, 1) == -EINVAL);
    require(record.begin_delete(6, members) == -ESTALE);
    require(record.begin_delete(7, duplicate) == -EINVAL);
    require(record.begin_delete(7, members) == 0);
    require(record.status() == immutable::decision::state::deleting);
    require(record.commit(7, winner, members, receipts, 2) == -ESTALE);
    require(record.acknowledge_delete(6, 1) == -ESTALE);
    require(record.acknowledge_delete(7, 1) == 0);
    require(record.acknowledge_delete(7, 1) == 0);
    require(record.acknowledge_delete(7, 4) == 0);
    require(record.begin_delete(7, members) == 0);
    require(record.acknowledge_delete(7, 2) == 0);
    require(record.status() == immutable::decision::state::deleting);
    require(record.acknowledge_delete(7, 3) == 0);
    require(record.begin_delete(7, members) == 0);
    require(record.status() == immutable::decision::state::deleted);
    require(record.reserve(7, winner) == -ESTALE);

    using operation = immutable::decision_operation;
    immutable::decision_table staged(7, members, 2);
    const immutable::decision_command reserve{operation::reserve, 7, "staged", winner};
    require(staged.stage(reserve, [](std::string object, immutable::decision candidate) {
        require(object == "staged" && candidate.status() == immutable::decision::state::reserved);
    }) == 0);
    require(staged.status("staged") == immutable::decision::state::absent);
    require(staged.stage(reserve, [&staged](std::string object, immutable::decision candidate) {
        staged.install(std::move(object), std::move(candidate));
    }) == 0);
    require(staged.status("staged") == immutable::decision::state::reserved);

    const std::array<immutable::decision_command, 9> log{{
        {operation::reserve, 7, "first", winner},
        {operation::reserve, 7, "first", loser},
        {operation::commit, 7, "missing", winner, receipts},
        {operation::commit, 7, "first", winner, receipts},
        {operation::reserve, 7, "second", loser},
        {operation::begin_delete, 7, "first"},
        {operation::acknowledge_delete, 7, "first", {}, {}, 1},
        {operation::acknowledge_delete, 7, "first", {}, {}, 2},
        {operation::acknowledge_delete, 7, "first", {}, {}, 3},
    }};
    const std::array<int, 9> outcomes{0, -EEXIST, -ENOENT, 0, 0, 0, 0, 0, 0};
    for (int replica = 0; replica < 2; ++replica) {
        immutable::decision_table table(7, members, 2);
        for (size_t index = 0; index < log.size(); ++index) {
            const auto entry = immutable::encode_decision(log[index]);
            require(entry.has_value());
            for (size_t length = 0; length < entry->size(); ++length) {
                require(!immutable::apply_decision_entry(table, std::string_view(*entry).substr(0, length)));
            }
            auto invalid_version = *entry;
            invalid_version[0] = 2;
            require(!immutable::apply_decision_entry(table, invalid_version));
            const auto result = immutable::apply_decision_entry(table, *entry);
            require(result && *result == outcomes[index]);
        }
        require(table.status("first") == immutable::decision::state::deleted);
        require(table.status("second") == immutable::decision::state::reserved);
        require(table.status("missing") == immutable::decision::state::absent);
    }
}
