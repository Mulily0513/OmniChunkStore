#pragma once

#include "decision_entry.h"
#include "pg/mutable/raftgroup/state_machine.h"

namespace immutable {

template <typename Persist>
void apply_decision(decision_table& table, const raft::entry& entry,
                    raft_index_t recovered_through, state_machine_apply* complete, Persist&& persist) {
    if (entry.index <= 0 || entry.type != RAFT_LOGTYPE_WRITE || !entry.payload.empty()) {
        complete->complete(-EINVAL);
        return;
    }
    const bool replayed = entry.index <= recovered_through;
    bool staged = false;
    const auto result = decode_decision(entry.metadata, [&](const decision_command& command) {
        if (replayed) return 0;
        return table.stage(command, [&](std::string object, decision record) {
            staged = true;
            persist(entry.index, std::move(object), std::move(record), complete);
        });
    });
    if (!result) {
        complete->complete(-EINVAL);
    } else if (replayed || (!staged && *result == 0)) {
        complete->complete(0);
    } else if (*result != 0) {
        complete->complete_applied(*result);
    }
}

}
