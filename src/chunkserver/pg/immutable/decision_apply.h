#pragma once

#include "decision_entry.h"
#include "pg/mutable/raftgroup/state_machine.h"

namespace immutable {

template <typename Persist>
void apply_decision(decision_table& table, const raft::entry& entry,
                    state_machine_apply* complete, Persist&& persist) {
    if (entry.type != RAFT_LOGTYPE_WRITE || !entry.payload.empty()) {
        complete->complete(-EINVAL);
        return;
    }
    const auto result = decode_decision(entry.metadata, [&](const decision_command& command) {
        return table.stage(command, [&](std::string object, decision record) {
            persist(entry.index, std::move(object), std::move(record), complete);
        });
    });
    if (!result) {
        complete->complete(-EINVAL);
    } else if (*result != 0) {
        complete->complete_applied(*result);
    }
}

}
