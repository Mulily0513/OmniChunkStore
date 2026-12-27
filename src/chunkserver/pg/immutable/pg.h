#pragma once

#include "checksum.h"
#include "pg/types.h"
#include "localstore/objectstore/object_store.h"
#include "runtime/memory/dma_buffer_pool.h"
#include "transport/generated/internal_osd.pb.h"
#include <algorithm>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string_view>

namespace msg { struct rpc_payload; }
class connect_cache;

namespace immutable {
inline constexpr uint32_t legacy_config_format = 1;
inline constexpr uint32_t variable_config_format = 2;
inline constexpr uint32_t quorum_config_format = 3;
inline constexpr uint32_t erasure_config_format = 4;
inline constexpr uint32_t sealed_config_bit = 1U << 31;
inline constexpr uint32_t staging_config_bit = 1U << 30;
inline constexpr uint32_t activated_config_bit = 1U << 29;
inline constexpr uint32_t config_state_bits = sealed_config_bit | staging_config_bit | activated_config_bit;
inline constexpr std::string_view staging_epoch_prefix = ".epoch.";
inline constexpr uint32_t native_record_format = 3;
inline constexpr uint32_t quorum_record_format = 4;
inline constexpr uint32_t erasure_record_format = 5;
using completion = std::function<void(int)>;
using dma_buffer = runtime::memory::dma_buffer;
using ChunkID = uint64_t;
namespace migration { struct source_record; class transfer; }
inline constexpr size_t attempt_id_size = 16;
inline constexpr size_t reclaim_key_size = sizeof(ChunkID) + attempt_id_size;

bool valid_config(const osd::immutable_config&, int node);
std::string partition_name(uint64_t pool, uint64_t id, uint64_t staging_epoch = 0);
int validate_native_record(const osd::immutable_record&, uint64_t epoch, ChunkID id, uint32_t format);
int decode_native_record(std::string_view data, uint64_t epoch, ChunkID id, osd::immutable_record*,
                         uint32_t format = native_record_format);

class pg : public std::enable_shared_from_this<pg> {
public:
    pg(int node, uint32_t shard, uint64_t pool, uint64_t id,
       spdk_blob* config_blob, osd::immutable_config config,
       object_store::container objects, std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool,
       bool config_durable = true, std::string migration_proof = {}, std::string retirement_proof = {});
    int status(uint64_t epoch) const;
    void seal(uint64_t epoch, completion done);
    void retire_source(uint64_t epoch, uint64_t target_epoch, std::span<const int32_t> targets,
                       std::string_view permit, completion);
    struct export_key {
        enum class kind { no_record, record, reclaim };
        kind type{};
        ChunkID id{};
        std::string reclaimed_attempt;
    };
    struct export_entry : export_key {
        osd::immutable_record record;
        dma_buffer payload;
    };
    class export_scan {
        friend class pg;
        export_scan(std::weak_ptr<pg> owner, object_store::const_iterator cursor)
          : _owner(std::move(owner)), _cursor(cursor) {}
        std::weak_ptr<pg> _owner;
        object_store::const_iterator _cursor;
    };
    using export_complete = std::function<void(int, std::optional<export_entry>)>;
    int begin_export(uint64_t epoch, std::shared_ptr<export_scan>& scan);
    int next_export_key(const std::shared_ptr<export_scan>&, std::optional<export_key>&);
    void next_export(std::shared_ptr<export_scan> scan, export_complete done);
    void read_export_chunk(uint64_t epoch, ChunkID, export_complete);
    int authorize_export(uint64_t source_epoch, uint64_t target_epoch,
                         std::span<const int32_t> targets, std::string_view permit);
    void migration_read(const osd::migration_read_request&, osd::migration_read_reply&, completion);
    void confirm_staging_config(completion);
    int migration_completion(const osd::immutable_config& source, std::string_view permit) const;
    void activate_staged(const osd::immutable_config& source, std::string_view permit, completion);
    std::optional<osd::immutable_config> migration_source(uint64_t target_epoch,
        std::span<const int32_t> sources, std::span<const int32_t> targets, ::pg::storage_policy) const;
    void install_staged_chunk(const osd::immutable_config& source, ChunkID,
                              std::span<const migration::source_record>, completion);
    void install_staged_reclaim(ChunkID, std::string_view attempt, completion);
    void read_staged_chunk(ChunkID, std::function<void(int, osd::immutable_record, dma_buffer)>);
    void freeze();
    void on_freeze(std::function<void()> handler);
    const auto& members() const { return _config.members(); }
    uint64_t placement_epoch() const { return _config.epoch(); }
    bool retired() const { return !_retirement_proof.empty(); }
    bool matches_activated(uint64_t epoch, std::span<const int32_t> layout, ::pg::storage_policy policy) const {
        return activated() && !_frozen && _config_sync == config_sync::durable && epoch == placement_epoch() &&
               policy == storage_policy() && std::equal(layout.begin(), layout.end(), members().begin(), members().end());
    }
    bool matches(const std::vector<::pg::osd_info_t>& members) const;
    std::optional<ChunkID> next_repair_candidate(ChunkID after) const;
    using repair_read_complete = std::function<void(int, osd::immutable_record, dma_buffer)>;
    void read_repair_source(ChunkID, repair_read_complete);
    bool quorum() const { return (_config.format() & ~config_state_bits) == quorum_config_format; }
    bool erasure() const { return (_config.format() & ~config_state_bits) == erasure_config_format; }
    ::pg::storage_policy storage_policy() const {
        if (erasure()) return ::pg::ec_policy(_config.erasure().data(), _config.erasure().parity());
        return quorum() ? ::pg::storage_policy::immutable_quorum : ::pg::storage_policy::immutable_all;
    }
    bool repairs() const { return quorum() || erasure() || (activated() && members().size() > 1); }
    bool repair_step(connect_cache&, uint64_t pool, uint64_t pg_id, completion);
    void repair_peer(std::shared_ptr<google::protobuf::RpcChannel>, uint64_t pool, uint64_t pg_id,
                     ChunkID id, int peer, completion);
    using repair_channels = std::vector<std::shared_ptr<google::protobuf::RpcChannel>>;
    void repair_ec_peer(repair_channels, uint64_t pool, uint64_t pg_id, ChunkID id, uint32_t slot, completion);
    void native(const osd::native_chunk_request*, osd::native_chunk_reply*, google::protobuf::Closure*,
                google::protobuf::RpcController*);
    void stop(completion);

private:
    friend class migration::transfer;
    struct ec_repair;
    static std::string native_key(ChunkID);
    int export_status(uint64_t epoch) const;
    int inspect_export_key(const std::string&, export_entry&) const;
    void read_export_entry(const std::string&, export_entry, export_complete);
    int record(const std::string&, osd::immutable_record*, ChunkID) const;
    int staged_record(const std::string&, ChunkID, osd::immutable_record&, std::string_view& crc) const;
    int staging_status(const osd::immutable_config& source) const;
    void persist_migration_completion(const osd::immutable_config& source, std::string_view permit, completion);
    void persist_staged_xattr(const std::string&, const char*, std::string_view, completion);
    int live_record(const std::string&, uint64_t epoch, osd::immutable_record*, ChunkID) const;
    void persist(const std::string&, const osd::immutable_record&, completion);
    void write_payload(const std::string&, std::string_view, completion, dma_buffer = {}, std::string_view = {});
    void read_verified(const std::string&, osd::immutable_record, checksum::range,
                       std::function<void(int, dma_buffer)>);
    void put_native(const std::string&, const osd::native_chunk_request&, osd::native_chunk_request::Operation,
                    const msg::rpc_payload*, completion);
    void commit_native(const std::string&, const osd::native_chunk_request&, completion);
    uint32_t record_format() const {
        return erasure() ? erasure_record_format : quorum() ? quorum_record_format : native_record_format;
    }
    bool accepts_fragment(const osd::ec_fragment&, uint64_t size) const;
    size_t certificate_size() const { return erasure() ? members().size() : 2; }
    void remove(const std::string&, completion, ChunkID);
    int reclaim_fence(const std::string&) const;
    void reclaim(const std::string&, const osd::native_chunk_request&, completion);
    template<class Mutation>
    void mutate(const std::string& name, completion, Mutation&&);
    void read_object(std::string name, ChunkID id, uint64_t epoch, uint64_t offset, uint64_t length,
                     osd::native_chunk_reply*, google::protobuf::Closure*, google::protobuf::RpcController*, bool verify_only = false);
    void finish_stop();
    void finish_seal();
    void finish_retirement();
    void sync_config_blob(completion);
    void index_repair_records();
    bool sealed() const { return (_config.format() & sealed_config_bit) != 0; }
    bool staging() const { return (_config.format() & staging_config_bit) != 0; }
    bool activated() const { return (_config.format() & activated_config_bit) != 0; }
    bool staging_ready() const { return staging() && !_frozen && _config_sync == config_sync::durable; }
    bool fenced() const { return _frozen || _seal_requested || sealed() || staging(); }

    int _node;
    uint32_t _shard;
    spdk_blob* _config_blob;
    osd::immutable_config _config;
    uint32_t _fragment_slot{};
    object_store _objects;
    std::shared_ptr<runtime::memory::dma_buffer_pool> _payload_pool;
    std::set<ChunkID> _committed;
    ChunkID _repair_after{};
    ChunkID _repair_candidate{};
    int _repair_member{};
    bool _repair_active{};
    std::set<std::string> _mutations;
    std::map<std::string, uint32_t> _readers;
    bool _frozen{false};
    bool _seal_requested{};
    bool _sealing_metadata{};
    bool _export_active{};
    enum class config_sync { durable, pending, flushing };
    config_sync _config_sync;
    std::string _migration_proof;
    bool _persisting_migration{};
    struct export_replay {
        std::string token;
        uint64_t ordinal{};
        osd::migration_read_request::Operation pass{};
        std::shared_ptr<export_scan> cursor;
        bool ended{};
    };
    std::string _export_permit;
    std::vector<int32_t> _export_order;
    std::map<int32_t, export_replay> _export_targets;
    std::string _retirement_proof;
    std::string _retirement_pending;
    completion _retire;
    bool _retiring_metadata{};
    std::optional<std::string> _staging_unflushed;
    std::function<void()> _on_freeze;
    completion _seal;
    completion _stop;
};

using pg_complete = std::function<void(int, std::shared_ptr<pg>)>;
void create(int node, uint32_t shard, uint64_t pool, uint64_t id,
            const std::vector<::pg::osd_info_t>& members,
            std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool, pg_complete complete, bool quorum = false,
            std::optional<osd::ec_layout> erasure = {}, uint64_t staging_epoch = 0);
int restore(int node, uint32_t shard, uint64_t pool, uint64_t id, spdk_blob* config,
            object_store::container objects, std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool,
            std::shared_ptr<pg>* result, uint64_t staging_epoch = 0);
}
