// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include <cstdint>
#include <functional>
#include <vector>

struct pg_leader_elected {
    int32_t leader_id;
    uint64_t pool_id;
    uint64_t pg_id;
    std::vector<int32_t> members;
    std::vector<int32_t> next_members;
    uint64_t term;
    uint32_t shard;
};

struct pg_membership_changed {
    int result;
    uint64_t pool_id;
    uint64_t pg_id;
    std::vector<int32_t> members;
    uint64_t committed_index;
    uint32_t shard;
};

struct immutable_target_completed {
    uint64_t pool_id;
    uint64_t pg_id;
    uint32_t shard;
    uint64_t epoch;
    std::vector<int32_t> members;
    bool activated{};
};

struct pg_event_handlers {
    using acknowledge = std::function<void(bool)>;
    std::function<void(pg_leader_elected)> leader_elected;
    std::function<void(uint64_t, uint64_t)> leadership_lost;
    // A successful acknowledgement means the control plane accepted the result.
    std::function<void(pg_membership_changed, acknowledge)> membership_changed;
    std::function<void(pg_membership_changed)> recovered_membership;
    std::function<void(uint64_t, uint64_t, uint32_t)> immutable_frozen;
    std::function<void(immutable_target_completed)> target_completed;
};
