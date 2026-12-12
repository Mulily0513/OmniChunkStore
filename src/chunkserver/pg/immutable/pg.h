// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once
#include "pg/types.h"
#include "localstore/objectstore/object_store.h"
#include "runtime/memory/dma_buffer_pool.h"
#include "transport/generated/internal_osd.pb.h"
#include <array>
#include <memory>
#include <map>
#include <set>
#include <string_view>

class connect_cache;
class raft_server_t;
namespace utils { struct osd_info_t; }
namespace immutable {
class decision_store;
using completion = std::function<void(int)>;

// Placement/frozen-state rejection is retryable, not a Chunk tombstone.
struct decision_identity;
int replica_status(bool frozen, const osd::immutable_config&,
                   const osd::immutable_replica_request&, bool decision_backed = false);

// Fixed-membership create-only PG. No Raft state, log, election or timer.
// Every method runs on the owning SPDK thread.
class pg : public std::enable_shared_from_this<pg> {
public:
    pg(int node, uint32_t shard, uint64_t pool, uint64_t id,
       spdk_blob* config_blob, osd::immutable_config config,
       object_store::container objects, std::shared_ptr<connect_cache> connections,
       std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool);
    const osd::immutable_config& config() const { return _config; }
    void persist_decision_activation(std::function<void(int)> complete);
    void persist_migration_activation(const decision_store& store, uint64_t fence_revision,
                                      const std::array<unsigned char, 32>& digest, completion complete);
    void fence_legacy_migration(completion complete);
    int visit_fenced_legacy_records(
        const std::function<int(const std::string&, const osd::immutable_record&)>& visit) const;
    int primary() const { return _config.members(0); }
    int status() const;
    bool uses_decision_raft() const { return bool(_decisions); }
    bool has_legacy_migration_fence() const { return _legacy_migration_fenced; }
    bool can_stage_migration() const {
        return _legacy_migration_fenced && _migration_fence_durable && !_migration_fence_syncing && !_decisions;
    }
    void stage_decision_raft(std::shared_ptr<const decision_store> store, std::weak_ptr<raft_server_t> raft);
    void import_staged_migration(uint64_t fence_revision, std::vector<std::pair<std::string, std::string>> records,
                                 const std::array<unsigned char, 32>& digest, completion complete);
    using migration_authorizer = std::function<void(uint64_t pool, uint64_t pg, uint64_t epoch, uint64_t fence_revision,
                                                     std::array<unsigned char, 32> digest, completion complete)>;
    void activate_staged_migration(uint64_t fence_revision, const std::array<unsigned char, 32>& digest,
                                   const migration_authorizer& authorize, completion complete);
    void freeze() { _frozen = true; }
    void use_decision_raft(std::shared_ptr<const decision_store> store, std::weak_ptr<raft_server_t> raft) {
        _decisions = std::move(store);
        _decision_raft = std::move(raft);
    }
    bool matches(const std::vector<::pg::osd_info_t>& members) const;
    void read(const osd::read_request*, osd::read_reply*, google::protobuf::Closure*,
              google::protobuf::RpcController* = nullptr);
    void replica(const osd::immutable_replica_request*, completion);
    void decide(const osd::immutable_replica_request&, std::shared_ptr<raft_server_t>, completion);
    void begin_delete(std::string_view object, completion);
    void resume_decision_work();
    void repair_decision_member(std::shared_ptr<raft_server_t> raft, int64_t term,
                                std::shared_ptr<osd::immutable_replica_request> request,
                                decision_identity identity, int target, int source_index, completion done);
    int stat(const std::string&, uint32_t*, uint64_t backup_epoch = 0) const;
    int list(const std::string&, const std::string&, uint32_t,
             std::vector<object_store::object_info>*, bool*) const;
    void stop(completion);
    static std::string digest(std::string_view);
private:
    static constexpr auto legacy_migration_fence = "immutable_legacy_migration_fence";
    void persist_config(osd::immutable_config config, completion complete);
    void stop_storage(completion done);
    void finish_migration_sync(completion complete, int result);
    void send(int, std::shared_ptr<osd::immutable_replica_request>, completion);
    int record(const std::string&, osd::immutable_record*) const;
    int verify_prepared(const osd::immutable_replica_request&) const;
    void persist(const std::string&, osd::immutable_record, completion);
    void reclaim(const std::string&, completion);
    void prepare(const osd::immutable_replica_request&, completion);
    void repair_source(const osd::immutable_replica_request&, completion);
    int _node;
    uint32_t _shard;
    uint64_t _pool, _id;
    spdk_blob* _config_blob;
    osd::immutable_config _config;
    object_store _objects;
    std::shared_ptr<connect_cache> _connections;
    std::shared_ptr<runtime::memory::dma_buffer_pool> _payload_pool;
    std::set<std::string> _replica_busy;
    // Async read pins prevent reclamation without serializing immutable readers.
    std::map<std::string, uint32_t> _readers;
    bool _frozen{false};
    bool _stopping{false};
    bool _legacy_migration_fenced{false};
    bool _migration_fence_syncing{false};
    completion _stop_after_migration_sync;
    bool _migration_fence_durable{false};
    std::shared_ptr<const decision_store> _decisions;
    std::shared_ptr<const decision_store> _staged_decisions;
    std::weak_ptr<raft_server_t> _decision_raft;
    std::pair<std::string, int32_t> _duty_cursor;
    std::pair<std::string, int32_t> _audit_cursor;
    bool _audit_turn{};
    uint64_t _next_duty_at{};
    bool _duty_inflight{};
};

using pg_complete = std::function<void(int, std::shared_ptr<pg>)>;
void create(int node, uint32_t shard, uint64_t pool, uint64_t id,
            const std::vector<::pg::osd_info_t>& members,
            std::shared_ptr<connect_cache> connections,
            std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool, pg_complete complete,
            bool requires_decision_raft = false, int32_t min_copy = 0);
int restore(int node, uint32_t shard, uint64_t pool, uint64_t id, spdk_blob* config,
            object_store::container objects, std::shared_ptr<connect_cache> connections,
            std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool,
            std::shared_ptr<pg>* result);
}
