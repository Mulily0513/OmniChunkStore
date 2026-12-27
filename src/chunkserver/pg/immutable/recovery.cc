// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "pg/types.h"
#include "pg/blob_types.h"
#include "pg.h"
#include "erasure.h"
#include "localstore/storage_manager.h"
#include "localstore/objectstore/blob_recovery.h"
#include "runtime/utils.h"
#include <algorithm>
#include <openssl/sha.h>

namespace immutable {
namespace {
constexpr auto migration_proof_key = "immutable_migration_complete_v1";
constexpr auto retirement_proof_key = "immutable_migration_retired_v1";

std::string migration_digest(const osd::immutable_config& source, const osd::immutable_config& target,
                             std::string_view permit) {
    const auto predecessor = source.SerializeAsString();
    const auto input = std::to_string(predecessor.size()) + ":" + predecessor + target.SerializeAsString() + std::string(permit);
    std::string digest(SHA256_DIGEST_LENGTH, '\0');
    if (!SHA256(reinterpret_cast<const unsigned char*>(input.data()), input.size(),
                reinterpret_cast<unsigned char*>(digest.data()))) return {};
    return digest;
}

int read_migration_proof(spdk_blob* blob, const char* key, bool allowed, std::string& proof) {
    const void* value = nullptr;
    size_t length = 0;
    const auto rc = spdk_blob_get_xattr_value(blob, key, &value, &length);
    if (rc) return rc == -ENOENT ? 0 : rc;
    if (!allowed || !value || length != SHA256_DIGEST_LENGTH) return -EILSEQ;
    proof.assign(static_cast<const char*>(value), length);
    return 0;
}
}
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
    const auto state = config.format() & config_state_bits;
    if ((config.epoch() > ::pg::fixed_placement_epoch) != bool(state & (staging_config_bit | activated_config_bit)) ||
        ((state & staging_config_bit) && state != staging_config_bit)) return false;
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
    if ((!staging_ready() && !activated()) || target_epoch != _config.epoch() || policy != storage_policy() || sources.empty() ||
        sources.size() != targets.size() || !std::equal(targets.begin(), targets.end(), members().begin(), members().end()))
        return {};
    auto source = _config;
    source.set_epoch(target_epoch - 1);
    source.set_format((source.format() & ~config_state_bits) | sealed_config_bit |
                      (source.epoch() > ::pg::fixed_placement_epoch ? activated_config_bit : 0));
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

int pg::migration_completion(const osd::immutable_config& source, std::string_view permit) const {
    if (const auto rc = staging_status(source)) return rc;
    if (permit.size() != 32) return -EINVAL;
    if (_migration_proof.empty()) return -ENOENT;
    const auto proof = migration_digest(source, _config, permit);
    return proof.empty() ? -EIO : (_migration_proof == proof ? 0 : -ESTALE);
}

void pg::activate_staged(const osd::immutable_config& source, std::string_view permit, completion done) {
    if (_frozen || sealed()) return done(-EAGAIN);
    auto next = _config;
    if (activated()) {
        next.set_format((next.format() & ~config_state_bits) | staging_config_bit);
        const auto proof = permit.size() == 32 ? migration_digest(source, next, permit) : std::string{};
        return done(!proof.empty() && proof == _migration_proof ? 0 : -ESTALE);
    }
    if (const auto rc = migration_completion(source, permit)) return done(rc);
    if (!_mutations.empty() || !_readers.empty()) return done(-EBUSY);
    next.set_format((next.format() & ~config_state_bits) | activated_config_bit);
    const auto value = next.SerializeAsString();
    const auto rc = spdk_blob_set_xattr(_config_blob, "immutable_config", value.data(), value.size());
    if (rc) return done(rc);
    _config_sync = config_sync::flushing;
    sync_config_blob([self = shared_from_this(), next = std::move(next), done = std::move(done)](int rc) mutable {
        if (!rc) {
            self->_config = std::move(next);
            self->index_repair_records();
        }
        self->_config_sync = config_sync::durable;
        done(rc ? rc : (self->_frozen ? -ESHUTDOWN : 0));
        self->finish_stop();
    });
}

void pg::persist_migration_completion(const osd::immutable_config& source, std::string_view permit, completion done) {
    const auto status = migration_completion(source, permit);
    if (status != -ENOENT) return done(status);
    if (_persisting_migration || _staging_unflushed || !_mutations.empty()) return done(-EBUSY);
    auto proof = migration_digest(source, _config, permit);
    if (proof.empty()) return done(-EIO);
    const auto rc = spdk_blob_set_xattr(_config_blob, migration_proof_key, proof.data(), proof.size());
    if (rc) return done(rc);
    _persisting_migration = true;
    auto complete = [self = shared_from_this(), proof = std::move(proof), done = std::move(done)](int rc) mutable {
        if (!rc) self->_migration_proof = std::move(proof);
        self->_persisting_migration = false;
        done(rc ? rc : (self->_frozen ? -ESHUTDOWN : 0));
        self->finish_stop();
    };
    sync_config_blob(std::move(complete));
}

void pg::sync_config_blob(completion complete) {
    spdk_blob_sync_md(_config_blob, [](void* arg, int rc) {
        const std::unique_ptr<completion> done(static_cast<completion*>(arg));
        (*done)(rc);
    }, new completion([shard = _shard, complete = std::move(complete)](int rc) mutable {
        if (rc) return complete(rc);
        storage_flush(shard, std::move(complete));
    }));
}

void pg::retire_source(uint64_t epoch, uint64_t target_epoch, std::span<const int32_t> targets,
                       std::string_view permit, completion done) {
    if (epoch != _config.epoch()) return done(-ESTALE);
    if (!sealed() || _frozen) return done(-EAGAIN);
    if (target_epoch <= epoch || target_epoch - epoch != 1 || permit.size() != 32 || targets.empty() ||
        targets.size() != static_cast<size_t>(members().size())) return done(-EINVAL);
    auto target = _config;
    target.set_epoch(target_epoch);
    target.set_format((target.format() & ~config_state_bits) | staging_config_bit);
    target.clear_members();
    for (const auto member : targets) target.add_members(member);
    if (!valid_config(target, targets.front())) return done(-EINVAL);
    auto proof = migration_digest(_config, target, permit);
    if (proof.empty()) return done(-EIO);
    if (!_retirement_proof.empty()) return done(_retirement_proof == proof ? 0 : -ESTALE);
    if (!_retirement_pending.empty()) {
        if (_retirement_pending != proof) return done(-ESTALE);
        if (_retire) return done(-EBUSY);
    } else {
        if (const auto rc = authorize_export(epoch, target_epoch, targets, permit)) return done(rc);
        _retirement_pending = std::move(proof);
        _export_targets.clear();
        _export_permit.clear();
        _export_order.clear();
    }
    _retire = std::move(done);
    finish_retirement();
}

void pg::finish_retirement() {
    if (!_retire || _export_active || _retiring_metadata) return;
    if (_frozen) return std::exchange(_retire, {})(-ESHUTDOWN);
    const auto rc = spdk_blob_set_xattr(_config_blob, retirement_proof_key, _retirement_pending.data(),
                                        _retirement_pending.size());
    if (rc) return std::exchange(_retire, {})(rc);
    _retiring_metadata = true;
    sync_config_blob([self = shared_from_this()](int rc) {
        self->_retiring_metadata = false;
        if (!rc) self->_retirement_proof = std::exchange(self->_retirement_pending, {});
        std::exchange(self->_retire, {})(rc);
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
        static_cast<bool>(config.format() & (staging_config_bit | activated_config_bit)) != (staging_epoch != 0) ||
        (staging_epoch && config.epoch() != staging_epoch)) return -EILSEQ;
    std::string proof, retirement;
    if (const auto rc = read_migration_proof(config_blob, migration_proof_key, staging_epoch != 0, proof)) return rc;
    if ((config.format() & activated_config_bit) && proof.empty()) return -EILSEQ;
    if (const auto rc = read_migration_proof(config_blob, retirement_proof_key, config.format() & sealed_config_bit,
                                             retirement)) return rc;
    for (const auto& [key, object] : objects) {
        if ((key.size() != sizeof(ChunkID) && key.size() != reclaim_key_size) ||
            std::string_view(key).substr(0, sizeof(ChunkID)) == std::string_view("\0\0\0\0\0\0\0\0", sizeof(ChunkID)) ||
            !object.origin.blob || object.recover.blob || !object.snap_list.empty()) return -EILSEQ;
    }
    take_recovered_blob(shard, config_blob);
    localstore::take_recovered_objects(shard, objects);
    // Restore the object index directly from the object blobs.
    *result = std::make_shared<pg>(node, shard, pool, id, config_blob,
                                  std::move(config), std::move(objects), std::move(payload_pool), true,
                                  std::move(proof), std::move(retirement));
    return 0;
}
}
