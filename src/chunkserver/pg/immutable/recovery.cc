// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "pg/types.h"
#include "pg/blob_types.h"
#include "pg.h"
#include "erasure.h"
#include "localstore/storage_manager.h"
#include "localstore/objectstore/blob_recovery.h"
#include "runtime/utils.h"
#include <algorithm>

namespace immutable {
std::string partition_name(uint64_t pool, uint64_t id, uint64_t staging_epoch) {
    auto name = std::to_string(pool) + "." + std::to_string(id);
    if (staging_epoch) name.append(staging_epoch_prefix).append(std::to_string(staging_epoch));
    return name;
}

bool valid_config(const osd::immutable_config& config, int node) {
    const auto count = config.members_size();
    const auto format = config.format() & ~config_state_bits;
    const auto replica_format = count == 3 ? legacy_config_format : variable_config_format;
    if (!config.epoch()) return false;
    if ((config.format() & staging_config_bit) &&
        (config.epoch() <= ::pg::fixed_placement_epoch || (config.format() & sealed_config_bit))) return false;
    if (format == erasure_config_format) {
        const auto& layout = config.erasure();
        const auto data = layout.data(), parity = layout.parity();
        if (layout.version() != 1 || !erasure::supported(data, parity) ||
            static_cast<uint32_t>(count) != data + parity) return false;
    } else if (config.has_erasure() || count < 1 || count > 3 ||
        (format != replica_format && !(count == 3 && format == quorum_config_format))) return false;
    std::set<int> seen;
    for (int member : config.members())
        if (member <= 0 || !seen.insert(member).second) return false;
    return seen.contains(node);
}

std::optional<osd::immutable_config> pg::migration_source(uint64_t target_epoch,
    std::span<const int32_t> sources, std::span<const int32_t> targets, ::pg::storage_policy policy) const {
    if (!staging_ready() || target_epoch != _config.epoch() || policy != storage_policy() || sources.empty() ||
        sources.size() != targets.size() || !std::equal(targets.begin(), targets.end(), members().begin(), members().end()))
        return {};
    auto source = _config;
    source.set_epoch(target_epoch - 1);
    source.set_format((source.format() & ~staging_config_bit) | sealed_config_bit);
    source.clear_members();
    for (const auto member : sources) source.add_members(member);
    if (!valid_config(source, sources.front())) return {};
    return source;
}

void pg::confirm_staging_config(completion done) {
    if (!staging() || _frozen) return done(-EAGAIN);
    if (_config_sync == config_sync::durable) return done(0);
    if (_config_sync == config_sync::flushing) return done(-EBUSY);
    _config_sync = config_sync::flushing;
    storage_flush(_shard, [self = shared_from_this(), done = std::move(done)](int rc) {
        self->_config_sync = rc ? config_sync::pending : config_sync::durable;
        done(rc ? rc : (self->_frozen ? -ESHUTDOWN : 0));
        self->finish_stop();
    });
}

namespace {
struct create_context {
    int node;
    uint32_t shard;
    uint64_t pool, id;
    log_xattr attrs;
    std::string config_bytes;
    osd::immutable_config config;
    std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool;
    pg_complete complete;
    spdk_blob* blob{nullptr};
    static void xattr(void* arg, const char* name, const void** value, size_t* length) {
        auto* ctx = static_cast<create_context*>(arg);
        static const blob_type type = blob_type::immutable_pg;
        if (!std::strcmp(name, "type")) { *value = &type; *length = sizeof(type); }
        else if (!std::strcmp(name, "immutable_config")) {
            *value = ctx->config_bytes.data(); *length = ctx->config_bytes.size();
        } else log_xattr::get_xattr_value(&ctx->attrs, name, value, length);
    }
};
}

void create(int node, uint32_t shard, uint64_t pool, uint64_t id,
            const std::vector<::pg::osd_info_t>& members,
            std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool, pg_complete complete, bool quorum,
            std::optional<osd::ec_layout> erasure, uint64_t staging_epoch) {
    osd::immutable_config config;
    config.set_epoch(staging_epoch ? staging_epoch : ::pg::fixed_placement_epoch);
    config.set_format(quorum ? quorum_config_format : (members.size() == 3 ? legacy_config_format : variable_config_format));
    if (erasure) {
        if (quorum) return complete(-EINVAL, {});
        config.set_format(erasure_config_format);
        *config.mutable_erasure() = std::move(*erasure);
    }
    for (const auto& member : members) config.add_members(member.node_id);
    if (staging_epoch) config.set_format(config.format() | staging_config_bit);
    if (!valid_config(config, node)) { complete(-EINVAL, {}); return; }
    if (!payload_pool || !payload_pool->initialized()) { complete(-ENOMEM, {}); return; }
    if (spdk_bs_get_io_unit_size(global_blobstore(shard)) != object_store::unit_size) {
        complete(-ENOTSUP, {});
        return;
    }
    auto* ctx = new create_context{node, shard, pool, id,
        {shard, partition_name(pool, id, staging_epoch)}, config.SerializeAsString(),
        config, std::move(payload_pool), std::move(complete)};
    spdk_blob_opts opts;
    spdk_blob_opts_init(&opts, sizeof(opts));
    opts.num_clusters = 0;
    static const char* names[] = {"type", "shard", "pg", "immutable_config"};
    opts.xattrs.names = const_cast<char**>(names);
    opts.xattrs.count = 4;
    opts.xattrs.ctx = ctx;
    opts.xattrs.get_value = create_context::xattr;
    storage_manager::create_open_blob(shard, opts, [ctx](spdk_blob* blob, int rc) {
        if (rc) { ctx->complete(rc, {}); delete ctx; return; }
        ctx->blob = blob;
        storage_flush(ctx->shard, [ctx](int rc) {
            auto instance = std::make_shared<pg>(ctx->node, ctx->shard, ctx->pool, ctx->id,
                ctx->blob, ctx->config, object_store::container{}, ctx->payload_pool, !rc);
            if (rc && !(ctx->config.format() & staging_config_bit)) instance->freeze();
            ctx->complete(rc, std::move(instance));
            delete ctx;
        });
    });
}

int restore(int node, uint32_t shard, uint64_t pool, uint64_t id, spdk_blob* config_blob,
            object_store::container objects,
            std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool,
            std::shared_ptr<pg>* result, uint64_t staging_epoch) {
    const void* value = nullptr;
    size_t length = 0;
    osd::immutable_config config;
    if (!payload_pool || !payload_pool->initialized()) return -ENOMEM;
    if (spdk_bs_get_io_unit_size(global_blobstore(shard)) != object_store::unit_size) return -ENOTSUP;
    if (spdk_blob_get_xattr_value(config_blob, "immutable_config", &value, &length) ||
        length > 4096 || !config.ParseFromArray(value, length) || !valid_config(config, node))
        return -EILSEQ;
    const auto attrs = log_xattr::parse_xattr(config_blob);
    if (!attrs || attrs->shard_id != shard || attrs->pg != partition_name(pool, id, staging_epoch) ||
        static_cast<bool>(config.format() & staging_config_bit) != (staging_epoch != 0) ||
        (staging_epoch && config.epoch() != staging_epoch)) return -EILSEQ;
    for (const auto& [key, object] : objects) {
        if ((key.size() != sizeof(ChunkID) && key.size() != reclaim_key_size) ||
            std::string_view(key).substr(0, sizeof(ChunkID)) == std::string_view("\0\0\0\0\0\0\0\0", sizeof(ChunkID)) ||
            !object.origin.blob || object.recover.blob || !object.snap_list.empty()) return -EILSEQ;
    }
    take_recovered_blob(shard, config_blob);
    localstore::take_recovered_objects(shard, objects);
    // Restore the object index directly from the object blobs.
    *result = std::make_shared<pg>(node, shard, pool, id, config_blob,
                                  std::move(config), std::move(objects), std::move(payload_pool));
    return 0;
}
}
