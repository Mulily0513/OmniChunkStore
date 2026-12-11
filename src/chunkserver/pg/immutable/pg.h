// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once
#include "pg/types.h"
#include "localstore/objectstore/object_store.h"
#include "runtime/memory/dma_buffer_pool.h"
#include "transport/generated/internal_osd.pb.h"
#include <memory>
#include <map>
#include <set>
#include <string_view>

class connect_cache;
namespace utils { struct osd_info_t; }
namespace immutable {
using completion = std::function<void(int)>;

// Placement/frozen-state rejection is retryable, not a Chunk tombstone.
int replica_status(bool frozen, const osd::immutable_config&,
                   const osd::immutable_replica_request&);

// Fixed-membership create-only PG. No Raft state, log, election or timer.
// Every method runs on the owning SPDK thread.
class pg : public std::enable_shared_from_this<pg> {
public:
    pg(int node, uint32_t shard, uint64_t pool, uint64_t id,
       spdk_blob* config_blob, osd::immutable_config config,
       object_store::container objects, std::shared_ptr<connect_cache> connections,
       std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool);
    int primary() const { return _config.members(0); }
    int status() const;
    void freeze() { _frozen = true; }
    bool matches(const std::vector<::pg::osd_info_t>& members) const;
    void put(const osd::put_request*, osd::write_reply*, google::protobuf::Closure*);
    void read(const osd::read_request*, osd::read_reply*, google::protobuf::Closure*,
              google::protobuf::RpcController* = nullptr);
    void remove(const osd::delete_request*, osd::delete_reply*, google::protobuf::Closure*);
    void replica(const osd::immutable_replica_request*, completion);
    int stat(const std::string&, uint32_t*) const;
    int list(const std::string&, const std::string&, uint32_t,
             std::vector<object_store::object_info>*, bool*) const;
    void stop(completion);
    static std::string digest(std::string_view);
private:
    void replicate(osd::immutable_replica_request, completion);
    void send(int, std::shared_ptr<osd::immutable_replica_request>, completion);
    int record(const std::string&, osd::immutable_record*) const;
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
    std::set<std::string> _busy, _replica_busy;
    // Async read pins prevent reclamation without serializing immutable readers.
    std::map<std::string, uint32_t> _readers;
    bool _frozen{false};
};

using pg_complete = std::function<void(int, std::shared_ptr<pg>)>;
void create(int node, uint32_t shard, uint64_t pool, uint64_t id,
            const std::vector<::pg::osd_info_t>& members,
            std::shared_ptr<connect_cache> connections,
            std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool, pg_complete complete);
int restore(int node, uint32_t shard, uint64_t pool, uint64_t id, spdk_blob* config,
            object_store::container objects, std::shared_ptr<connect_cache> connections,
            std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool,
            std::shared_ptr<pg>* result);
}
