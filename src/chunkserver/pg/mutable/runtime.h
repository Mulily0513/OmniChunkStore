// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include "pg/mutable/pg.h"
#include "pg/events.h"
#include "pg/types.h"
#include "runtime/utils.h"

class pg_group_t;
struct spdk_blob;
namespace immutable { class pg; }

// Shared Mutable PG execution resources, including the Shard heartbeat pollers.
class mutable_runtime {
public:
    using created = std::function<void(int, std::shared_ptr<mutable_pg>)>;

    mutable_runtime(int node, std::shared_ptr<connect_cache>, int heartbeat, int lease, int election);
    ~mutable_runtime();
    std::shared_ptr<raft_server_t> find_raft(uint32_t shard, uint64_t pool, uint64_t pg);
    void start(utils::complete_fun done, void* arg);
    void stop(uint32_t shard, utils::complete_fun done, void* arg);
    void create(uint32_t shard, uint64_t pool, uint64_t pg, std::vector<pg::osd_info_t>,
                std::shared_ptr<const pg_event_handlers>, created);
    void restore(uint32_t shard, uint64_t pool, uint64_t pg, spdk_blob*, object_store::container,
                 std::shared_ptr<const pg_event_handlers>, created);
    void create_decision(uint32_t shard, uint64_t pool, uint64_t pg,
                         std::vector<pg::osd_info_t>, std::shared_ptr<immutable::pg>,
                         utils::complete_fun, void*, spdk_blob* bootstrap_log = nullptr,
                         bool stage_migration = false);
    bool has_decision_membership(uint32_t shard, uint64_t pool, uint64_t pg);
    void load_decision(uint32_t shard, uint64_t pool, uint64_t pg, spdk_blob*,
                       std::shared_ptr<immutable::pg>, utils::complete_fun, void*, bool stage_migration = false);
    void erase(uint32_t shard, uint64_t pool, uint64_t pg, std::shared_ptr<mutable_pg>,
               utils::complete_fun, void*);

private:
    std::unique_ptr<pg_group_t> _group;
    std::shared_ptr<connect_cache> _connections;
};
