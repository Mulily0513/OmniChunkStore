// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

namespace raft_error {
// Reserved values also appear on the internal replication RPC wire.
enum {
    ONE_VOTING_CHANGE_ONLY = -136,
    SHUTDOWN = -137,
    NOMEM = -138,
    NEEDS_SNAPSHOT = -139,
    SNAPSHOT_IN_PROGRESS = -140,
    SNAPSHOT_ALREADY_LOADED = -141,
    INVALID_CFG_CHANGE = -142,
    LOG_NOT_MATCH = -145,
    SNAPSHOT_WAIT_APPLY = -154,
    DISK_NOT_EMPTY = -155,
    LAST = -200,
};
} // namespace raft_error
