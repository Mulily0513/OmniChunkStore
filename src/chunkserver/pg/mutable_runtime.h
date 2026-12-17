// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include "pg/events.h"
#include "pg/types.h"
#include "runtime/utils.h"

#include <memory>

class connect_cache;
class pg_group_t;
class pg_manager;
class mutable_pg;
struct recovered_pg_partition;

// Shared Mutable PG execution resources, including the Shard heartbeat pollers.
class mutable_runtime {
public:
    mutable_runtime(int node, std::shared_ptr<connect_cache>, int heartbeat, int lease, int election);
    ~mutable_runtime();
    void start(utils::complete_fun done, void* arg);
    void stop(uint32_t shard, utils::complete_fun done, void* arg);

private:
    friend class pg_manager;
    using created = std::function<void(int, std::shared_ptr<mutable_pg>)>;
    void create(uint32_t shard, uint64_t pool, uint64_t pg, std::vector<pg::osd_info_t>,
                std::shared_ptr<const pg_event_handlers>, created);
    void restore(uint32_t shard, uint64_t pool, uint64_t pg, recovered_pg_partition,
                 std::shared_ptr<const pg_event_handlers>, created);
    void erase(uint32_t shard, uint64_t pool, uint64_t pg, std::shared_ptr<mutable_pg>,
               utils::complete_fun, void*);

    std::unique_ptr<pg_group_t> _group;
};
