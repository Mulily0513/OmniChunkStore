// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "pg/types.h"
#include "pg/blob_types.h"
#include "pg.h"
#include "decision_store.h"
#include "localstore/core/blob_manager.h"
#include "localstore/objectstore/blob_recovery.h"
#include "runtime/utils.h"
#include <algorithm>

namespace immutable {
namespace {
bool valid_config(const osd::immutable_config& config, int node) {
    if (!config.epoch() || config.members_size() == 0) return false;
    if (config.immutable_min_copy() < 0 || config.immutable_min_copy() > config.members_size()) return false;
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
            bool requires_decision_raft, int32_t min_copy) {
    osd::immutable_config config;
    config.set_epoch(1); // v1 never reconfigures an existing replica set.
    config.set_requires_decision_raft(requires_decision_raft);
    config.set_decision_bootstrap_pending(requires_decision_raft);
    config.set_immutable_min_copy(min_copy);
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

void pg::persist_decision_activation(std::function<void(int)> complete) {
    if (has_legacy_migration_fence()) return complete(-EAGAIN);
    if (!_config.decision_bootstrap_pending()) return complete(0);
    auto active = _config;
    active.clear_decision_bootstrap_pending();
    persist_config(std::move(active), [self = shared_from_this(), complete = std::move(complete)](int result) {
        if (!result) self->_frozen = false;
        complete(result);
    });
}

void pg::persist_migration_activation(const decision_store& store, uint64_t fence_revision,
                                      const std::array<unsigned char, 32>& digest, completion complete) {
    if (_stopping) return complete(-ESHUTDOWN);
    if (!_migration_fence_durable || _migration_fence_syncing || !_replica_busy.empty()) return complete(-EAGAIN);
    if (_staged_decisions && _staged_decisions.get() != &store) return complete(-EINVAL);
    const std::span<const int32_t> members(_config.members().data(), _config.members_size());
    const auto minimum = _config.immutable_min_copy() ? static_cast<size_t>(_config.immutable_min_copy()) : members.size();
    if (!store.matches_placement(_pool, _id, _config.epoch(), members, minimum) ||
        !store.has_durable_migration_seal(fence_revision, digest)) return complete(-EINVAL);
    auto active = _config;
    active.set_requires_decision_raft(true);
    active.clear_decision_bootstrap_pending();
    _migration_fence_syncing = true;
    persist_config(std::move(active), [self = shared_from_this(), complete = std::move(complete)](int result) mutable {
        if (!result) self->_legacy_migration_fenced = false;
        if (!result && self->_staged_decisions) {
            self->_decisions = std::move(self->_staged_decisions);
            if (!self->_stopping) self->_frozen = false;
        }
        self->finish_migration_sync(std::move(complete), result);
    });
}

void pg::persist_config(osd::immutable_config config, completion complete) {
    const auto bytes = config.SerializeAsString();
    const auto result = spdk_blob_set_xattr(_config_blob, "immutable_config", bytes.data(), bytes.size());
    if (result) return complete(result);
    auto* callback = new std::function<void(int)>(
      [self = shared_from_this(), config = std::move(config), complete = std::move(complete)](int result) mutable {
          if (result) return complete(result);
          storage_flush(self->_shard, [self, config = std::move(config), complete = std::move(complete)](int result) mutable {
              if (!result) self->_config = std::move(config);
              complete(result);
          });
      });
    spdk_blob_sync_md(_config_blob, [](void* arg, int result) {
        std::unique_ptr<std::function<void(int)>> callback(static_cast<std::function<void(int)>*>(arg));
        (*callback)(result);
    }, callback);
}

void pg::fence_legacy_migration(completion complete) {
    if (_stopping) return complete(-ESHUTDOWN);
    if (_config.requires_decision_raft() || _decisions) return complete(-EINVAL);
    if (_migration_fence_durable) return complete(0);
    _legacy_migration_fenced = true;
    freeze();
    if (!_replica_busy.empty() || _migration_fence_syncing) return complete(-EAGAIN);
    constexpr char marker = 1;
    const auto rc = spdk_blob_set_xattr(_config_blob, legacy_migration_fence, &marker, sizeof(marker));
    if (rc) return complete(rc);
    _migration_fence_syncing = true;
    auto* callback = new completion([self = shared_from_this(), complete = std::move(complete)](int result) mutable {
        auto finished = [self, complete = std::move(complete)](int result) mutable {
            self->_migration_fence_durable = result == 0;
            self->finish_migration_sync(std::move(complete), result);
        };
        if (result) return finished(result);
        storage_flush(self->_shard, std::move(finished));
    });
    spdk_blob_sync_md(_config_blob, [](void* arg, int result) {
        std::unique_ptr<completion> callback(static_cast<completion*>(arg));
        (*callback)(result);
    }, callback);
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
