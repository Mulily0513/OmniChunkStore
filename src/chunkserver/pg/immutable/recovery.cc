// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "pg/types.h"
#include "pg/blob_types.h"
#include "pg.h"
#include "localstore/core/blob_manager.h"
#include "localstore/objectstore/blob_recovery.h"
#include "runtime/utils.h"
#include <algorithm>

namespace immutable {
namespace {
bool valid_config(const osd::immutable_config& config, int node) {
    if (!config.epoch() || config.members_size() == 0) return false;
    std::set<int> seen;
    for (int member : config.members())
        if (member <= 0 || !seen.insert(member).second) return false;
    return seen.contains(node);
}

struct create_context {
    int node;
    uint32_t shard;
    uint64_t pool, id;
    log_xattr attrs;
    std::string config_bytes;
    osd::immutable_config config;
    std::shared_ptr<connect_cache> connections;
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
            std::shared_ptr<connect_cache> connections,
            std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool, pg_complete complete,
            bool requires_decision_raft) {
    osd::immutable_config config;
    config.set_epoch(1); // v1 never reconfigures an existing replica set.
    config.set_requires_decision_raft(requires_decision_raft);
    for (const auto& member : members) config.add_members(member.node_id);
    if (!valid_config(config, node)) { complete(-EINVAL, {}); return; }
    if (!payload_pool || !payload_pool->initialized()) { complete(-ENOMEM, {}); return; }
    auto* ctx = new create_context{node, shard, pool, id,
        {shard, std::to_string(pool) + "." + std::to_string(id)}, config.SerializeAsString(),
        config, std::move(connections), std::move(payload_pool), std::move(complete)};
    spdk_blob_opts opts;
    spdk_blob_opts_init(&opts, sizeof(opts));
    opts.num_clusters = 0;
    static const char* names[] = {"type", "shard", "pg", "immutable_config"};
    opts.xattrs.names = const_cast<char**>(names);
    opts.xattrs.count = 4;
    opts.xattrs.ctx = ctx;
    opts.xattrs.get_value = create_context::xattr;
    spdk_bs_create_blob_ext(global_blobstore(shard), &opts, [](void* arg, spdk_blob_id blobid, int rc) {
        auto* ctx = static_cast<create_context*>(arg);
        if (rc) { ctx->complete(rc, {}); delete ctx; return; }
        spdk_bs_open_blob(global_blobstore(ctx->shard), blobid, [](void* arg, spdk_blob* blob, int rc) {
            auto* ctx = static_cast<create_context*>(arg);
            if (rc) { ctx->complete(rc, {}); delete ctx; return; }
            ctx->blob = blob;
            storage_flush(ctx->shard, [ctx](int rc) {
                auto instance = std::make_shared<pg>(ctx->node, ctx->shard, ctx->pool, ctx->id,
                    ctx->blob, ctx->config, object_store::container{}, ctx->connections, ctx->payload_pool);
                if (rc) instance->freeze();
                ctx->complete(rc, std::move(instance));
                delete ctx;
            });
        }, ctx);
    }, ctx);
}

int restore(int node, uint32_t shard, uint64_t pool, uint64_t id, spdk_blob* config_blob,
            object_store::container objects, std::shared_ptr<connect_cache> connections,
            std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool,
            std::shared_ptr<pg>* result) {
    const void* value = nullptr;
    size_t length = 0;
    osd::immutable_config config;
    if (!payload_pool || !payload_pool->initialized()) return -ENOMEM;
    if (spdk_blob_get_xattr_value(config_blob, "immutable_config", &value, &length) ||
        length > 4096 || !config.ParseFromArray(value, length) || !valid_config(config, node))
        return -EILSEQ;
    take_recovered_blob(shard, config_blob);
    localstore::take_recovered_objects(shard, objects);
    // Restore the object index directly from the object blobs.
    *result = std::make_shared<pg>(node, shard, pool, id, config_blob,
                                  std::move(config), std::move(objects), std::move(connections), std::move(payload_pool));
    return 0;
}
}
