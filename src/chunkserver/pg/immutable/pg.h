#pragma once

#include "checksum.h"
#include "pg/types.h"
#include "localstore/objectstore/object_store.h"
#include "runtime/memory/dma_buffer_pool.h"
#include "transport/generated/internal_osd.pb.h"
#include <map>
#include <memory>
#include <set>
#include <string_view>

namespace immutable {
inline constexpr uint32_t disk_format = 1;
inline constexpr uint32_t native_record_format = 3;
inline constexpr int replica_count = 3;
inline constexpr size_t max_object_name_size = 4072 - 9 - sizeof("name") + 1;
using completion = std::function<void(int)>;
using dma_buffer = runtime::memory::dma_buffer;
using ChunkID = uint64_t;

bool valid_config(const osd::immutable_config&, int node);
int decode_record(std::string_view data, uint64_t epoch, osd::immutable_record*);
int decode_native_record(std::string_view data, uint64_t epoch, ChunkID id, osd::immutable_record*);

class pg : public std::enable_shared_from_this<pg> {
public:
    pg(int node, uint32_t shard, uint64_t pool, uint64_t id,
       spdk_blob* config_blob, osd::immutable_config config,
       object_store::container objects, std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool,
       object_store::container native_objects = {});
    int status(uint64_t epoch) const;
    void freeze();
    void on_freeze(std::function<void()> handler);
    const auto& members() const { return _config.members(); }
    bool matches(const std::vector<::pg::osd_info_t>& members) const;
    void read(const osd::read_request*, osd::read_reply*, google::protobuf::Closure*,
              google::protobuf::RpcController*);
    void replica(const osd::immutable_replica_request&, completion);
    void native(const osd::native_chunk_request*, osd::native_chunk_reply*, google::protobuf::Closure*,
                google::protobuf::RpcController*);
    int stat(const std::string&, uint64_t epoch, uint32_t*) const;
    int list(const std::string&, const std::string&, uint32_t, uint64_t epoch,
             std::vector<object_store::object_info>*, bool*) const;
    void stop(completion);
    static std::string digest(std::string_view);

private:
    object_store& objects(ChunkID id) { return id ? _native_objects : _objects; }
    const object_store& objects(ChunkID id) const { return id ? _native_objects : _objects; }
    int record(const std::string&, osd::immutable_record*, ChunkID = 0) const;
    int live_record(const std::string&, uint64_t epoch, osd::immutable_record*, ChunkID = 0) const;
    void persist(const std::string&, const osd::immutable_record&, completion);
    void write_payload(const std::string&, std::string_view, completion, ChunkID = 0);
    void read_verified(const std::string&, osd::immutable_record, checksum::range,
                       std::function<void(int, dma_buffer)>);
    void put(const osd::immutable_replica_request&, completion);
    void put_native(const std::string&, const osd::native_chunk_request&, completion);
    void remove(const std::string&, completion, ChunkID = 0);
    template<class Mutation>
    void mutate(const std::string& name, ChunkID id, completion, Mutation&&);
    template<class Key, class Reply>
    void read_object(Key key, ChunkID id, uint64_t epoch, uint64_t offset, uint64_t length,
                     Reply*, google::protobuf::Closure*, google::protobuf::RpcController*);
    void finish_stop();

    int _node;
    uint32_t _shard;
    spdk_blob* _config_blob;
    osd::immutable_config _config;
    object_store _objects;
    object_store _native_objects;
    std::shared_ptr<runtime::memory::dma_buffer_pool> _payload_pool;
    std::set<std::string> _mutations;
    std::map<std::string, uint32_t> _readers;
    std::set<std::string> _native_mutations;
    std::map<std::string, uint32_t> _native_readers;
    bool _frozen{false};
    std::function<void()> _on_freeze;
    completion _stop;
};

using pg_complete = std::function<void(int, std::shared_ptr<pg>)>;
void create(int node, uint32_t shard, uint64_t pool, uint64_t id,
            const std::vector<::pg::osd_info_t>& members,
            std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool, pg_complete complete);
int restore(int node, uint32_t shard, uint64_t pool, uint64_t id, spdk_blob* config,
            object_store::container objects, std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool,
            std::shared_ptr<pg>* result, object_store::container native_objects = {});
}
