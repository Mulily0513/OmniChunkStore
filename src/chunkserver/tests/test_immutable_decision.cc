#include "../pg/immutable/decision_apply.h"

#include <cstdlib>

static void require(bool condition) {
    if (!condition) std::abort();
}

struct apply_result {
    int io{1};
    int proposal{1};
};

class capture_apply final : public state_machine_apply {
public:
    explicit capture_apply(apply_result& result) : _result(result) {}
    void finish(int rc) override { _result = {rc, proposal_result()}; }
private:
    apply_result& _result;
};

static void test_apply_boundary() {
    const std::array<int32_t, 3> members{1, 2, 3};
    immutable::decision_table table(7, members, 2);
    using operation = immutable::decision_operation;
    using state = immutable::decision::state;
    raft::entry entry;
    entry.index = 9;
    entry.metadata = *immutable::encode_decision({operation::reserve, 7, "object", {{1}, 41}});
    apply_result result;
    for (const int failure : {-EIO, 0}) {
        immutable::apply_decision(table, entry, 0, new capture_apply(result),
          [&](auto index, std::string object, immutable::decision record, state_machine_apply* complete) {
              require(index == 9 && object == "object" && table.status(object) == state::absent);
              if (!failure) table.install(std::move(object), std::move(record));
              complete->complete(failure);
          });
        require(result.io == failure && result.proposal == 0);
        require(table.status("object") == (failure ? state::absent : state::reserved));
    }
    auto unexpected_persist = [](auto&&...) { std::abort(); };
    entry.metadata = *immutable::encode_decision({operation::reserve, 7, "object", {{2}, 41}});
    immutable::apply_decision(table, entry, 0, new capture_apply(result), unexpected_persist);
    require(result.io == 0 && result.proposal == -EEXIST);
    entry.payload = "not metadata";
    immutable::apply_decision(table, entry, 0, new capture_apply(result), unexpected_persist);
    require(result.io == -EINVAL && result.proposal == 0);

    entry.payload.clear();
    require(table.apply({operation::begin_delete, 7, "object"}) == 0);
    for (const auto member : members) {
        require(table.apply({operation::acknowledge_delete, 7, "object", {}, {}, member}) == 0);
    }
    immutable::apply_decision(table, entry, 10, new capture_apply(result), unexpected_persist);
    require(result.io == 0 && result.proposal == 0);
    require(table.status("object") == state::deleted);
    entry.index = 11;
    immutable::apply_decision(table, entry, 10, new capture_apply(result), unexpected_persist);
    require(result.io == 0 && result.proposal == -ESTALE);
    require(table.status("object") == state::deleted);
}

static void test_record_recovery() {
    using state = immutable::decision::state;
    const std::array<int32_t, 3> members{1, 2, 3};
    immutable::decision record(7);
    const immutable::decision_identity identity{{0x80}, 41};
    require(record.reserve(7, identity) == 0);
    auto recovered = immutable::decision::decode_record(7, members, record.encode_record());
    require(recovered && recovered->reserve(7, identity) == 0);
    require(recovered->reserve(7, {{0x81}, 41}) == -EEXIST);
    require(recovered->begin_delete(7, members) == 0);
    require(recovered->acknowledge_delete(7, 1) == 0);
    auto bytes = recovered->encode_record();
    require(!immutable::decision::decode_record(7, members, std::string_view(bytes).substr(0, bytes.size() - 1)));
    recovered = immutable::decision::decode_record(7, members, bytes);
    require(recovered && recovered->status() == state::deleting);
    require(recovered->acknowledge_delete(7, 2) == 0 && recovered->status() == state::deleting);
    require(recovered->acknowledge_delete(7, 3) == 0 && recovered->status() == state::deleted);
    recovered = immutable::decision::decode_record(7, members, recovered->encode_record());
    require(recovered && recovered->reserve(7, identity) == -ESTALE);
}

static void test_stage_import() {
    const std::array<int32_t, 3> members{3, 5, 7};
    immutable::decision_table table(7, members, 2);
    using state = immutable::decision::state;
    std::string tombstone(38, '\0');
    tombstone[0] = 2;
    tombstone[1] = 4;
    size_t installed = 0;
    auto accept = [&](std::string object, immutable::decision record) {
        ++installed;
        require(table.status(object) == state::absent);
        table.install(std::move(object), std::move(record));
    };
    require(table.stage_import(6, "deleted", tombstone, accept) == -ESTALE);
    require(table.stage_import(7, "deleted", tombstone.substr(0, 37), accept) == -EINVAL);
    require(table.stage_import(7, "deleted", tombstone, accept) == 0);
    require(table.status("deleted") == state::deleted);
    require(table.stage_import(7, "deleted", tombstone, accept) == 0 && installed == 1);
    tombstone[1] = 1;
    require(table.stage_import(7, "deleted", tombstone, accept) == -EEXIST && installed == 1);
}

static void test_apply_import() {
    const std::array<int32_t, 3> members{3, 5, 7};
    immutable::decision_table table(7, members, 2);
    using state = immutable::decision::state;
    std::string tombstone(38, '\0');
    tombstone[0] = 2;
    tombstone[1] = 4;
    immutable::decision_command command{immutable::decision_operation::import_record, 7, "imported"};
    command.imported_record = tombstone;
    raft::entry entry;
    entry.index = 3;
    entry.metadata = *immutable::encode_decision(command);
    for (int failure : {-EIO, 0}) {
        apply_result result;
        immutable::apply_decision(table, entry, 0, new capture_apply(result),
          [&](auto index, std::string object, immutable::decision record, state_machine_apply* complete) {
              require(index == 3 && table.status(object) == state::absent);
              if (!failure) table.install(std::move(object), std::move(record));
              complete->complete(failure);
          });
        require(result.io == failure && table.status("imported") == (failure ? state::absent : state::deleted));
    }
    apply_result duplicate;
    ++entry.index;
    immutable::apply_decision(table, entry, 0, new capture_apply(duplicate),
      [](auto&&...) { require(false); });
    require(duplicate.io == 0 && duplicate.proposal == 0);
}

int main() {
    test_stage_import();
    test_apply_import();
    test_apply_boundary();
    test_record_recovery();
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
    require(std::ranges::equal(record.pending_publish(), members));
    require(record.acknowledge_publish(7, loser, 1, members) == -EEXIST);
    require(record.acknowledge_publish(7, winner, 4, members) == -EINVAL);
    require(record.acknowledge_publish(7, winner, 1, members) == 0);
    require(record.acknowledge_publish(7, winner, 1, members) == 0);
    require(record.commit(7, winner, members, receipts, 2) == 0);
    auto recovered_commit = immutable::decision::decode_record(7, members, record.encode_record());
    require(recovered_commit && std::ranges::equal(recovered_commit->pending_publish(), std::span(members).subspan(1)));
    auto legacy_commit = record.encode_record().substr(0, 38);
    legacy_commit[0] = 1;
    auto recovered_legacy = immutable::decision::decode_record(7, members, legacy_commit);
    require(recovered_legacy && std::ranges::equal(recovered_legacy->pending_publish(), members));
    require(record.acknowledge_delete(7, 1) == -EINVAL);
    require(record.begin_delete(6, members) == -ESTALE);
    require(record.begin_delete(7, duplicate) == -EINVAL);
    require(record.begin_delete(7, members) == 0);
    require(record.status() == immutable::decision::state::deleting);
    require(record.pending_publish().empty());
    require(record.acknowledge_publish(7, winner, 2, members) == -ESTALE);
    auto recovered_delete = immutable::decision::decode_record(7, members, record.encode_record());
    require(recovered_delete.has_value());
    require(recovered_delete->acknowledge_publish(7, winner, 2, members) == -ESTALE);
    require(recovered_delete->status() == immutable::decision::state::deleting);
    require(recovered_delete->pending_publish().empty());
    require(std::ranges::equal(recovered_delete->pending_delete(), members));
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
        const auto snapshot = table.snapshot_records();
        require(snapshot.size() == 2 && snapshot[0].first == "first" && snapshot[1].first == "second");
        immutable::decision_table restored(7, members, 2);
        for (const auto& [object, bytes] : snapshot) {
            require(!restored.restore_record(object, {}));
            require(restored.restore_record(object, bytes));
            require(!restored.restore_record(object, bytes));
        }
        require(restored.snapshot_records() == snapshot);
        require(restored.apply({operation::reserve, 7, "first", winner}) == -ESTALE);
    }
}
