#include "pg.h"
#include "erasure.h"
#include "migration.h"
#include "localstore/storage_manager.h"
#include "pg/blob_types.h"
#include "runtime/utils.h"
#include "runtime/observability/io_metrics.h"
#include "transport/rpc/rpc_controller.h"

#include <algorithm>
#include <cstring>
#include <endian.h>

namespace immutable {
static_assert(object_store::blob_size == checksum::max_size);
static_assert(checksum::block_size % object_store::unit_size == 0);

std::string pg::native_key(ChunkID id) {
    id = htobe64(id);
    return std::string(reinterpret_cast<const char*>(&id), sizeof(id));
}

namespace {
constexpr uint32_t owned_record_format_offset = 3;

std::string attempt_key(const std::string& name, std::string_view owner) {
    return std::string(name).append(owner);
}

bool valid_certificate(const google::protobuf::RepeatedField<int32_t>& prepared,
                       const google::protobuf::RepeatedField<int32_t>& members, size_t count) {
    if (static_cast<size_t>(prepared.size()) != count) return false;
    for (auto iter = prepared.begin(); iter != prepared.end(); ++iter) {
        if (std::find(prepared.begin(), iter, *iter) != iter ||
            std::find(members.begin(), members.end(), *iter) == members.end()) return false;
    }
    return true;
}

bool same_fragment(const osd::ec_fragment& left, const osd::ec_fragment& right) {
    return left.layout_version() == right.layout_version() && left.slot() == right.slot() &&
        left.original_size() == right.original_size() && left.content_id() == right.content_id();
}

constexpr auto staged_record_key = "immutable_migration_v1";

void append_word(std::string& output, uint32_t word) {
    word = htole32(word);
    output.append(reinterpret_cast<const char*>(&word), sizeof(word));
}

uint32_t read_word(std::string_view input) {
    uint32_t word;
    std::memcpy(&word, input.data(), sizeof(word));
    return le32toh(word);
}
}

pg::pg(int node, uint32_t shard, uint64_t pool, uint64_t id, spdk_blob* config_blob,
       osd::immutable_config config, object_store::container objects,
       std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool, bool config_durable, std::string migration_proof,
       std::string retirement_proof)
  : _node(node), _shard(shard), _config_blob(config_blob), _config(std::move(config)),
    _objects(storage_manager::open_object_store(shard)),
    _payload_pool(std::move(payload_pool)), _config_sync(config_durable ? config_sync::durable : config_sync::pending),
    _migration_proof(std::move(migration_proof)), _retirement_proof(std::move(retirement_proof)) {
    const auto name = partition_name(pool, id, staging() || activated() ? _config.epoch() : 0);
    _objects.set_pg(name + ::pg::native_object_namespace_suffix);
    _objects.load(std::move(objects));
    if (erasure())
        _fragment_slot = std::find(members().begin(), members().end(), _node) - members().begin();
    index_repair_records();
}

void pg::index_repair_records() {
    if (!fenced() && repairs()) {
        _objects.visit_names([this](const std::string& key) {
            if (key.size() != sizeof(ChunkID)) return 0;
            ChunkID id;
            std::memcpy(&id, key.data(), sizeof(id));
            id = be64toh(id);
            osd::immutable_record value;
            if (!live_record(key, _config.epoch(), &value, id) &&
                (value.state() == osd::immutable_record::COMMITTED || value.state() == osd::immutable_record::MIGRATED))
                _committed.insert(id);
            return 0;
        });
    }
}

void pg::freeze() {
    if (std::exchange(_frozen, true)) return;
    if (_on_freeze) std::exchange(_on_freeze, {})();
}

void pg::on_freeze(std::function<void()> handler) {
    if (fenced()) handler();
    else _on_freeze = std::move(handler);
}

int pg::status(uint64_t epoch) const {
    return fenced() || epoch != _config.epoch() ? -EAGAIN : 0;
}

bool pg::matches(const std::vector<::pg::osd_info_t>& members) const {
    if (members.size() != static_cast<size_t>(_config.members_size())) return false;
    if (erasure())
        return std::equal(members.begin(), members.end(), _config.members().begin(),
            [](const auto& member, int node) { return member.node_id == node; });
    std::set<int> nodes;
    for (const auto& member : members) nodes.insert(member.node_id);
    return nodes == std::set<int>(_config.members().begin(), _config.members().end());
}

bool pg::accepts_fragment(const osd::ec_fragment& fragment, uint64_t size) const {
    const auto& layout = _config.erasure();
    return erasure() && fragment.layout_version() == layout.version() && fragment.slot() == _fragment_slot &&
        fragment.original_size() <= checksum::max_size && fragment.content_id().size() == erasure::content_id_size &&
        size == (fragment.original_size() + layout.data() - 1) / layout.data();
}

std::optional<ChunkID> pg::next_repair_candidate(ChunkID after) const {
    if (fenced()) return std::nullopt;
    const auto candidate = _committed.upper_bound(after);
    if (candidate == _committed.end()) return std::nullopt;
    return *candidate;
}

int decode_native_record(std::string_view value, uint64_t epoch, ChunkID id, osd::immutable_record* out, uint32_t format) {
    if (value.size() <= sizeof(uint32_t) || value.size() > 4096) return -EILSEQ;
    uint32_t expected;
    std::memcpy(&expected, value.data() + value.size() - sizeof(expected), sizeof(expected));
    value.remove_suffix(sizeof(expected));
    if (checksum::crc32c(value) != le32toh(expected) || !out->ParseFromArray(value.data(), value.size())) return -EILSEQ;
    return validate_native_record(*out, epoch, id, format);
}

int validate_native_record(const osd::immutable_record& record, uint64_t epoch, ChunkID id, uint32_t format) {
    if ((format != native_record_format && format != quorum_record_format && format != erasure_record_format) || !id ||
        record.format() != (record.attempt_id().empty() ? format : format + owned_record_format_offset) ||
        record.epoch() != epoch || record.chunk_id() != id ||
        (!record.attempt_id().empty() && record.attempt_id().size() != attempt_id_size)) return -EILSEQ;
    const bool committed = record.state() == osd::immutable_record::COMMITTED;
    const bool deleted = record.state() == osd::immutable_record::DELETED;
    const bool erasure = format == erasure_record_format;
    const auto& prepared = record.prepared_osds();
    if (record.has_fragment() != (erasure && !deleted)) return -EILSEQ;
    if (committed) {
        const auto count = prepared.size();
        if ((erasure ? (count != 3 && count != 6 && count != 10) : count != 2) || prepared[0] <= 0 ||
            !std::is_sorted(prepared.begin(), prepared.end()) ||
            std::adjacent_find(prepared.begin(), prepared.end()) != prepared.end()) return -EILSEQ;
    } else if (!prepared.empty()) return -EILSEQ;
    if (deleted)
        return !record.size() && record.crc32c_le().empty() ? 0 : -EILSEQ;
    const bool valid_state = record.state() == osd::immutable_record::MIGRATED ||
        (format == native_record_format && record.state() == osd::immutable_record::LIVE) ||
        (format != native_record_format && (record.state() == osd::immutable_record::PREPARED || committed));
    return valid_state && record.size() <= checksum::max_size &&
        record.crc32c_le().size() == checksum::encoded_size(record.size()) ? 0 : -EILSEQ;
}

int pg::record(const std::string& name, osd::immutable_record* out, ChunkID id) const {
    std::string_view value;
    const auto rc = _objects.get_xattr(name, "immutable_record", value);
    if (rc == -ENODATA && activated()) {
        std::string_view crc;
        if (const auto status = staged_record(name, id, *out, crc)) return status;
        out->set_epoch(_config.epoch());
        if (out->state() != osd::immutable_record::DELETED) {
            out->set_state(osd::immutable_record::MIGRATED);
            out->clear_prepared_osds();
            out->set_crc32c_le(crc.data(), crc.size());
            if (erasure()) {
                out->mutable_fragment()->set_slot(_fragment_slot);
                if (!accepts_fragment(out->fragment(), out->size())) return -EILSEQ;
            }
        }
        return 0;
    }
    if (rc) return rc;
    const auto result = decode_native_record(value, _config.epoch(), id, out, record_format());
    if (result) return result;
    if (out->state() == osd::immutable_record::MIGRATED && (!activated() || _migration_proof.empty())) return -EILSEQ;
    if (out->state() == osd::immutable_record::COMMITTED &&
        !valid_certificate(out->prepared_osds(), members(), certificate_size())) return -EILSEQ;
    if (erasure() && out->state() != osd::immutable_record::DELETED &&
        !accepts_fragment(out->fragment(), out->size())) return -EILSEQ;
    if (out->state() != osd::immutable_record::DELETED) {
        uint32_t stored_size{};
        if (!_objects.stat_size(name, &stored_size) || stored_size != std::max<uint32_t>(out->size(), 1))
            return -EILSEQ;
    }
    return 0;
}

void pg::persist(const std::string& name, const osd::immutable_record& record, completion done) {
    auto encoded = record.SerializeAsString();
    const auto crc = htole32(checksum::crc32c(encoded));
    encoded.append(reinterpret_cast<const char*>(&crc), sizeof(crc));
    _objects.persist_xattr(name, "immutable_record", encoded,
      [self = shared_from_this(), id = record.chunk_id(), state = record.state(), done = std::move(done)](int rc) {
          if (rc) self->freeze();
          else if (self->repairs()) {
              if (state == osd::immutable_record::COMMITTED || state == osd::immutable_record::MIGRATED)
                  self->_committed.insert(id);
              else if (state == osd::immutable_record::DELETED) self->_committed.erase(id);
          }
          done(rc);
      });
}

void pg::write_payload(const std::string& name, std::string_view data, completion done, dma_buffer payload, std::string_view owner) {
    const auto logical_size = std::max<size_t>(1, data.size());
    const auto io_size = utils::align_up<size_t>(logical_size, object_store::unit_size);
    const bool borrowed = payload && payload.data() == data.data() && io_size <= payload.capacity() &&
        reinterpret_cast<uintptr_t>(payload.data()) % object_store::unit_size == 0;
    if (!borrowed) {
        auto destination = _payload_pool->allocate(logical_size);
        if (!destination) return done(-EBUSY);
        if (!data.empty()) {
            std::memcpy(destination.data(), data.data(), data.size());
            observability::observe_payload(observability::payload_stage::pg_prepare, data.size());
            if (payload)
                observability::observe_payload(observability::payload_stage::alignment_fallback, data.size());
        }
        payload = std::move(destination);
    }
    if (io_size > data.size()) std::memset(payload.data() + data.size(), 0, io_size - data.size());
    observability::observe_immutable_write(data.size(), borrowed);
    auto* bytes = payload.data();
    _objects.write_staged(name, bytes, logical_size,
      [self = shared_from_this(), payload = std::move(payload), done = std::move(done)](void*, int rc) mutable {
          payload = {};
          if (rc) return done(rc);
          storage_flush(self->_shard, std::move(done));
      }, nullptr, owner);
}

void pg::read_verified(const std::string& name, osd::immutable_record value, checksum::range range,
                       std::function<void(int, dma_buffer)> done) {
    if (!range.bytes) return done(0, {});
    const auto io_size = utils::align_up<size_t>(range.bytes, object_store::unit_size);
    auto payload = _payload_pool->allocate_range(io_size);
    if (!payload) return done(-EBUSY, {});
    auto* bytes = payload.data();
    _objects.read(name, range.start, bytes, io_size,
      [value = std::move(value), range, payload = std::move(payload), done = std::move(done)](void*, int rc) mutable {
          if (rc) { payload = {}; return done(rc, {}); }
          const std::string_view data(payload.data(), range.bytes);
          const bool valid = checksum::verify(data, std::string_view(value.crc32c_le()).substr(
              range.start / checksum::block_size * checksum::entry_size, checksum::encoded_size(range.bytes)));
          if (!valid) { payload = {}; return done(-EILSEQ, {}); }
          done(0, std::move(payload));
      }, nullptr);
}

void pg::put_native(const std::string& name, const osd::native_chunk_request& request,
                    osd::native_chunk_request::Operation op, const msg::rpc_payload* external, completion done) {
    const auto id = request.chunk_id();
    using operation = osd::native_chunk_request;
    const bool repair = op == operation::REPAIR;
    const bool migrated_repair = repair && !request.migration_proof().empty();
    const bool prepare = repair || op == operation::PREPARE;
    const auto bytes = external ? std::string_view(external->data.get(), external->size) : std::string_view(request.data());
    if (repair && bytes.size() != request.length()) return done(-EINVAL);
    if (migrated_repair) {
        if (!activated() || request.migration_proof() != _migration_proof) return done(-ESTALE);
        if (request.prepared_osds_size()) return done(-EINVAL);
    } else if (repair && !valid_certificate(request.prepared_osds(), members(), certificate_size())) return done(-EINVAL);
    osd::immutable_record value;
    const auto rc = record(name, &value, id);
    if (!rc) {
        if (value.state() == osd::immutable_record::DELETED) return done(-ESTALE);
        if ((!prepare && request.attempt_id().empty()) || value.attempt_id() != request.attempt_id() ||
            value.size() != bytes.size() || value.crc32c_le() != request.crc32c_le() ||
            (erasure() && !same_fragment(value.fragment(), request.fragment()))) return done(-EEXIST);
        if (!checksum::verify(bytes, request.crc32c_le())) return done(-EINVAL);
        if (!repair) return done(0);
        if (migrated_repair != (value.state() == osd::immutable_record::MIGRATED)) return done(-ESTALE);
        if (!migrated_repair && !erasure()) return commit_native(name, request, std::move(done));
    } else if (rc == -ENODATA) {
        std::string_view owner;
        const auto ownership = _objects.get_xattr(name, "staging_id", owner);
        if (ownership != 0 && ownership != -ENODATA) return done(ownership);
        if (owner != request.attempt_id()) return done(-EEXIST);
        if (owner.empty() && !repair) return done(-EILSEQ);
    } else if (rc != -ENOENT) return done(rc);
    if (!checksum::verify(bytes, request.crc32c_le())) return done(-EINVAL);
    value.Clear();
    value.set_epoch(_config.epoch());
    value.set_chunk_id(id);
    value.set_format(record_format() + (request.attempt_id().empty() ? 0 : owned_record_format_offset));
    value.set_state(migrated_repair ? osd::immutable_record::MIGRATED : repair ? osd::immutable_record::COMMITTED :
                    prepare ? osd::immutable_record::PREPARED : osd::immutable_record::LIVE);
    if (repair && !migrated_repair) {
        *value.mutable_prepared_osds() = request.prepared_osds();
        std::sort(value.mutable_prepared_osds()->begin(), value.mutable_prepared_osds()->end());
    }
    value.set_size(bytes.size());
    value.set_crc32c_le(request.crc32c_le());
    value.set_attempt_id(request.attempt_id());
    if (erasure()) *value.mutable_fragment() = request.fragment();
    write_payload(name, bytes,
      [self = shared_from_this(), name, value = std::move(value), done = std::move(done)](int result) mutable {
        if (result) return done(result);
        self->persist(name, value, std::move(done));
      }, external && external->dma_owner ? *external->dma_owner : dma_buffer{}, request.attempt_id());
}

void pg::commit_native(const std::string& name, const osd::native_chunk_request& request, completion done) {
    const auto& prepared = request.prepared_osds();
    if (!valid_certificate(prepared, members(), certificate_size())) return done(-EINVAL);
    osd::immutable_record value;
    if (const auto rc = record(name, &value, request.chunk_id())) return done(rc);
    if (value.state() == osd::immutable_record::DELETED) return done(-ESTALE);
    if (value.attempt_id() != request.attempt_id() || value.size() != request.length() || value.crc32c_le() != request.crc32c_le() ||
        (erasure() && !same_fragment(value.fragment(), request.fragment()))) return done(-EEXIST);
    if (value.state() == osd::immutable_record::COMMITTED || value.state() == osd::immutable_record::MIGRATED) return done(0);
    value.set_state(osd::immutable_record::COMMITTED);
    *value.mutable_prepared_osds() = prepared;
    std::sort(value.mutable_prepared_osds()->begin(), value.mutable_prepared_osds()->end());
    persist(name, value, std::move(done));
}

int pg::reclaim_fence(const std::string& key) const {
    std::string_view value;
    const auto rc = _objects.get_xattr(key, "immutable_reclaimed", value);
    if (rc) return rc;
    return value == "1" ? 0 : -EILSEQ;
}

void pg::reclaim(const std::string& name, const osd::native_chunk_request& request, completion done) {
    const auto id = request.chunk_id();
    const auto key = attempt_key(name, request.attempt_id());
    osd::immutable_record value;
    const auto rc = record(name, &value, id);
    bool owned = !rc && value.attempt_id() == request.attempt_id();
    if (rc == -ENODATA) {
        std::string_view owner;
        const auto ownership = _objects.get_xattr(name, "staging_id", owner);
        if (ownership || owner.size() != attempt_id_size) return done(ownership == -ENODATA || !ownership ? -EILSEQ : ownership);
        owned = owner == request.attempt_id();
    } else if (rc && rc != -ENOENT) return done(rc);
    auto reclaimed = [self = shared_from_this(), name, id,
        owned,
        done = std::move(done)](int result) mutable {
        if (result) { self->freeze(); return done(result); }
        if (owned) return self->_objects.delete_object(name,
            [self, id, done = std::move(done)](void*, int result) mutable {
                if (result) { self->freeze(); return done(result); }
                storage_flush(self->_shard, [self, id, done = std::move(done)](int result) mutable {
                    if (result) self->freeze();
                    else self->_committed.erase(id);
                    done(result);
                });
            }, nullptr);
        done(0);
    };
    const auto fenced = reclaim_fence(key);
    if (!fenced) return _objects.release_payload(key, std::move(reclaimed));
    if (fenced != -ENOENT && fenced != -ENODATA) return reclaimed(fenced);
    auto persist_fence = [self = shared_from_this(), key, reclaimed = std::move(reclaimed)](int result) mutable {
        if (result) return reclaimed(result);
        self->_objects.persist_xattr(key, "immutable_reclaimed", "1",
            [self, key, reclaimed = std::move(reclaimed)](int result) mutable {
                if (result) return reclaimed(result);
                self->_objects.release_payload(key, std::move(reclaimed));
            });
    };
    if (fenced == -ENOENT) return write_payload(key, {}, std::move(persist_fence));
    persist_fence(0);
}

void pg::remove(const std::string& name, completion done, ChunkID id) {
    osd::immutable_record value;
    const auto rc = record(name, &value, id);
    if (rc && rc != -ENOENT && rc != -ENODATA) return done(rc);
    if (!rc && value.state() == osd::immutable_record::DELETED) return _objects.release_payload(name, std::move(done));
    value.Clear();
    value.set_epoch(_config.epoch());
    value.set_chunk_id(id);
    value.set_format(record_format());
    value.set_state(osd::immutable_record::DELETED);
    auto tombstone = [self = shared_from_this(), name, value, done = std::move(done)](int rc) mutable {
        if (rc) return done(rc);
        self->persist(name, value, [self, name, done = std::move(done)](int rc) mutable {
            if (rc) return done(rc);
            self->_objects.release_payload(name, std::move(done));
        });
    };
    if (rc == -ENOENT) return write_payload(name, {}, std::move(tombstone));
    tombstone(0);
}

template<class Mutation>
void pg::mutate(const std::string& name, completion done, Mutation&& run) {
    if (_readers.contains(name) || !_mutations.insert(name).second) return done(-EBUSY);
    auto finish = [self = shared_from_this(), name, done = std::move(done)](int rc) {
        self->_mutations.erase(name);
        done(rc);
        self->finish_stop();
    };
    run(name, std::move(finish));
}

int pg::staged_record(const std::string& name, ChunkID id, osd::immutable_record& source,
                      std::string_view& crc) const {
    std::string_view encoded;
    if (const auto rc = _objects.get_xattr(name, staged_record_key, encoded)) return rc;
    if (encoded.size() < 2 * sizeof(uint32_t) || encoded.size() > 4096) return -EILSEQ;
    const auto expected = read_word(encoded.substr(encoded.size() - sizeof(uint32_t)));
    encoded.remove_suffix(sizeof(uint32_t));
    if (checksum::crc32c(encoded) != expected) return -EILSEQ;
    const auto witness_size = read_word(encoded);
    encoded.remove_prefix(sizeof(uint32_t));
    if (!witness_size || witness_size > encoded.size() ||
        !source.ParseFromArray(encoded.data(), witness_size) ||
        validate_native_record(source, _config.epoch() - 1, id, record_format()) ||
        source.state() == osd::immutable_record::PREPARED ||
        (source.state() == osd::immutable_record::MIGRATED && source.epoch() <= ::pg::fixed_placement_epoch)) return -EILSEQ;
    crc = encoded.substr(witness_size);
    if (crc.size() != checksum::encoded_size(source.size()) ||
        (!erasure() && crc != source.crc32c_le())) return -EILSEQ;
    if (source.state() != osd::immutable_record::DELETED) {
        uint32_t size{};
        if (!_objects.stat_size(name, &size) || size != std::max<uint32_t>(source.size(), 1)) return -EILSEQ;
    }
    return 0;
}

void pg::persist_staged_xattr(const std::string& name, const char* key, std::string_view value, completion done) {
    _staging_unflushed = name;
    _objects.persist_xattr(name, key, value, [self = shared_from_this(), done = std::move(done)](int rc) mutable {
        if (!rc) self->_staging_unflushed.reset();
        done(rc);
    });
}

int pg::staging_status(const osd::immutable_config& source) const {
    if (!staging_ready()) return -EAGAIN;
    if (source.epoch() != _config.epoch() - 1 || !(source.format() & sealed_config_bit) ||
        (source.format() & ~config_state_bits) != (_config.format() & ~config_state_bits) ||
        source.members_size() != _config.members_size() ||
        !valid_config(source, source.members(0)) ||
        (erasure() && (source.erasure().data() != _config.erasure().data() ||
                       source.erasure().parity() != _config.erasure().parity()))) return -ESTALE;
    return 0;
}

void pg::install_staged_chunk(const osd::immutable_config& source, ChunkID id,
                              std::span<const migration::source_record> records, completion done) {
    if (const auto rc = staging_status(source)) return done(rc);
    if (!_migration_proof.empty()) return done(-EROFS);
    if (_persisting_migration) return done(-EBUSY);
    const auto key = native_key(id);
    if (!_mutations.empty() || (_staging_unflushed && *_staging_unflushed != key)) return done(-EBUSY);
    std::array<std::string_view, erasure::max_slots> attempts;
    if (records.size() > attempts.size()) return done(-EINVAL);
    size_t fenced{};
    for (const auto& item : records) {
        if (!item.record || item.record->attempt_id().empty()) continue;
        const auto& attempt = item.record->attempt_id();
        if (attempt.size() != attempt_id_size) return done(-EILSEQ);
        const auto rc = reclaim_fence(attempt_key(key, attempt));
        if (!rc) attempts[fenced++] = attempt;
        else if (rc != -ENOENT) return done(rc == -ENODATA ? -EAGAIN : rc);
    }
    migration::merged_chunk chunk;
    if (const auto rc = migration::merge(source, id, records, std::span(attempts).first(fenced), chunk)) return done(rc);
    mutate(key, std::move(done), [&](const auto& name, completion finish) {
        using action = migration::merged_chunk::action;
        osd::immutable_record existing;
        std::string_view stored_crc;
        const auto state = staged_record(name, id, existing, stored_crc);
        if (state && state != -ENOENT && state != -ENODATA) return finish(state);
        if (chunk.result == action::discard) return finish(!state || _staging_unflushed ? -EEXIST : 0);
        const bool deleted = chunk.result == action::tombstone;
        if (!state && existing.state() == osd::immutable_record::DELETED && !deleted) return finish(-ESTALE);

        auto bytes = chunk.replicated_payload;
        dma_buffer payload;
        if (!deleted && erasure()) {
            payload = _payload_pool->allocate(std::max<uint32_t>(chunk.witness->size(), 1));
            if (!payload) return finish(-EBUSY);
            const std::span<char> fragment(payload.data(), chunk.witness->size());
            if (const auto rc = migration::materialize_fragment(_config.erasure(), chunk, _fragment_slot, fragment))
                return finish(rc);
            bytes = {fragment.data(), fragment.size()};
        }
        const auto witness = chunk.witness->SerializeAsString();
        const auto crc = checksum::encode(bytes);
        if (!state && !deleted && (stored_crc != crc || existing.SerializeAsString() != witness))
            return finish(-EEXIST);
        std::string encoded;
        append_word(encoded, witness.size());
        encoded.append(witness).append(crc);
        append_word(encoded, checksum::crc32c(encoded));
        if (encoded.size() > 4096) return finish(-E2BIG);
        auto persist = [self = shared_from_this(), name, deleted, encoded = std::move(encoded),
                        finish = std::move(finish)](int rc) mutable {
            if (rc) return finish(rc);
            self->persist_staged_xattr(name, staged_record_key, encoded,
              [self, name, deleted, finish = std::move(finish)](int rc) mutable {
                  if (rc || !deleted) return finish(rc);
                  self->_objects.release_payload(name, std::move(finish));
              });
        };
        if (deleted && state != -ENOENT) return persist(0);
        write_payload(name, bytes, std::move(persist), std::move(payload));
    });
}

void pg::install_staged_reclaim(ChunkID id, std::string_view attempt, completion done) {
    if (!staging_ready()) return done(-EAGAIN);
    if (!_migration_proof.empty()) return done(-EROFS);
    if (_persisting_migration) return done(-EBUSY);
    if (!id || attempt.size() != attempt_id_size) return done(-EINVAL);
    auto name = native_key(id);
    const auto key = attempt_key(name, attempt);
    if (!_mutations.empty() || (_staging_unflushed && *_staging_unflushed != key)) return done(-EBUSY);
    mutate(name, std::move(done), [&](const auto& name, completion finish) {
        osd::immutable_record existing;
        std::string_view crc;
        const auto state = staged_record(name, id, existing, crc);
        if (!state && existing.attempt_id() == attempt) return finish(-EEXIST);
        if (state && state != -ENOENT && state != -ENODATA) return finish(state);
        const auto fence = reclaim_fence(key);
        if (fence && fence != -ENOENT && fence != -ENODATA) return finish(fence);
        auto persist = [self = shared_from_this(), key, finish = std::move(finish)](int rc) mutable {
            if (rc) return finish(rc);
            self->persist_staged_xattr(key, "immutable_reclaimed", "1",
              [self, key, finish = std::move(finish)](int rc) mutable {
                  if (rc) return finish(rc);
                  self->_objects.release_payload(key, std::move(finish));
              });
        };
        if (fence != -ENOENT) return persist(0);
        write_payload(key, {}, std::move(persist));
    });
}

void pg::read_staged_chunk(ChunkID id, std::function<void(int, osd::immutable_record, dma_buffer)> done) {
    if (!staging_ready()) return done(-EAGAIN, {}, {});
    if (!id) return done(-EINVAL, {}, {});
    const auto name = native_key(id);
    if (_mutations.contains(name) || _staging_unflushed == name) return done(-EBUSY, {}, {});
    osd::immutable_record source;
    std::string_view crc;
    if (const auto rc = staged_record(name, id, source, crc)) return done(rc, {}, {});
    if (source.state() == osd::immutable_record::DELETED) return done(0, std::move(source), {});
    osd::immutable_record verification;
    verification.set_crc32c_le(crc.data(), crc.size());
    const auto range = checksum::cover(source.size(), 0, source.size());
    ++_readers[name];
    read_verified(name, std::move(verification), range,
      [self = shared_from_this(), name, source = std::move(source), done = std::move(done)](int rc, dma_buffer data) mutable {
          const auto entry = self->_readers.find(name);
          if (!--entry->second) self->_readers.erase(entry);
          if (rc) done(rc, {}, {});
          else done(0, std::move(source), std::move(data));
          self->finish_stop();
      });
}

int pg::live_record(const std::string& name, uint64_t epoch, osd::immutable_record* value, ChunkID id) const {
    if (const auto rc = status(epoch)) return rc;
    if (_mutations.contains(name)) return -EAGAIN;
    const auto rc = record(name, value, id);
    if (!rc && !value->attempt_id().empty()) {
        const auto fenced = reclaim_fence(attempt_key(name, value->attempt_id()));
        if (fenced != -ENOENT) return fenced == 0 || fenced == -ENODATA ? -ENOENT : fenced;
    }
    if (rc == -ENODATA || (!rc && value->state() != osd::immutable_record::LIVE &&
                                  value->state() != osd::immutable_record::COMMITTED &&
                                  value->state() != osd::immutable_record::MIGRATED)) return -ENOENT;
    return rc;
}

void pg::read_repair_source(ChunkID id, repair_read_complete done) {
    if (!repairs()) return done(-ENOTSUP, {}, {});
    auto name = native_key(id);
    osd::immutable_record value;
    if (const auto rc = live_record(name, _config.epoch(), &value, id)) return done(rc, {}, {});
    const auto range = checksum::cover(value.size(), 0, value.size());
    ++_readers[name];
    auto finish = [self = shared_from_this(), name, value, done = std::move(done)](int rc, dma_buffer payload) mutable {
        auto reader = self->_readers.find(name);
        if (--reader->second == 0) self->_readers.erase(reader);
        if (!rc && self->fenced()) rc = -EAGAIN;
        if (rc) done(rc, {}, {});
        else done(0, std::move(value), std::move(payload));
        self->finish_stop();
    };
    read_verified(name, std::move(value), range, std::move(finish));
}

void pg::read_object(std::string name, ChunkID id, uint64_t epoch, uint64_t offset, uint64_t length,
                     osd::native_chunk_reply* response, google::protobuf::Closure* done, google::protobuf::RpcController* controller,
                     bool verify_only) {
    auto finish = [response, done](int rc) { response->set_state(rc); done->Run(); };
    osd::immutable_record value;
    if (const auto rc = live_record(name, epoch, &value, id))
        return finish(verify_only && rc == -ENOENT && value.state() == osd::immutable_record::DELETED ? -ESTALE : rc);
    if (verify_only) length = value.size();
    auto range = checksum::cover(value.size(), offset, length);
    if (erasure()) {
        *response->mutable_fragment() = value.fragment();
        response->set_size(value.size());
        response->set_attempt_id(value.attempt_id());
    }
    if (!range.length) return finish(0);
    ++_readers[name];
    read_verified(name, std::move(value), range,
      [self = shared_from_this(), name, response, finish, range, controller, verify_only](int rc, dma_buffer payload) {
          auto complete = [self, finish](int result) {
              finish(result);
              self->finish_stop();
          };
          auto& readers = self->_readers;
          auto reader = readers.find(name);
          if (--reader->second == 0) readers.erase(reader);
          if (!rc && verify_only && self->fenced()) rc = -EAGAIN;
          if (!rc && !verify_only) {
              auto* transport = dynamic_cast<msg::rpc_controller*>(controller);
              if (transport && range.length >= 1024 * 1024) {
                  auto attached = msg::rpc_payload::from_dma(osd::native_chunk_reply::kDataFieldNumber,
                        payload, range.skip, range.length);
                  if (attached && transport->attach_payload(msg::rpc_controller::direction::response,
                                                              *response, std::move(*attached)))
                      return complete(0);
              }
              response->set_data(payload.data() + range.skip, range.length);
              observability::observe_payload(observability::payload_stage::pg_read_inline, range.length);
          }
          complete(rc);
      });
}

void pg::native(const osd::native_chunk_request* request, osd::native_chunk_reply* response,
                google::protobuf::Closure* done, google::protobuf::RpcController* controller) {
    using operation = osd::native_chunk_request;
    auto finish = [response, done](int rc) { response->set_state(rc); done->Run(); };
    const auto id = request->chunk_id();
    auto op = request->operation();
    bool owned = true;
    switch (op) {
    case operation::OWNED_PUT: op = operation::PUT; break;
    case operation::OWNED_PREPARE: op = operation::PREPARE; break;
    case operation::OWNED_COMMIT: op = operation::COMMIT; break;
    case operation::OWNED_REPAIR: op = operation::REPAIR; break;
    case operation::RECLAIM: break;
    default: owned = false; break;
    }
    const bool writes_payload = op == operation::PUT || op == operation::PREPARE || op == operation::REPAIR;
    const bool supplies_certificate = op == operation::COMMIT || op == operation::REPAIR;
    const bool fragment_write = erasure() && (writes_payload || op == operation::COMMIT) && op != operation::PUT;
    auto external = msg::rpc_controller::take_request_bytes(controller);
    if (!id || (owned ? request->attempt_id().size() != attempt_id_size : !request->attempt_id().empty()) ||
        fragment_write != request->has_fragment() ||
        (external && (!writes_payload || !request->data().empty() ||
                             external->field_number != operation::kDataFieldNumber)) ||
        (!writes_payload && !request->data().empty()) ||
        (!writes_payload && op != operation::COMMIT && !request->crc32c_le().empty()) ||
        (!supplies_certificate && request->prepared_osds_size()) ||
        (op != operation::REPAIR && !request->migration_proof().empty()) ||
        (op != operation::READ && request->offset()) ||
        (op != operation::READ && !supplies_certificate && request->length())) return finish(-EINVAL);
    if (const auto rc = status(request->epoch())) return finish(rc);
    if (request->target_osd() != _node) return finish(-EAGAIN);
    const bool verify_only = op == operation::VERIFY_FRAGMENT;
    const bool access = op == operation::READ || op == operation::STAT || op == operation::DELETE || op == operation::RECLAIM || verify_only;
    if (request->ec_access_version() != (erasure() && access ? _config.erasure().version() : 0))
        return finish(-ENOTSUP);
    if (((quorum() || erasure()) && op == operation::PUT) || (verify_only && !erasure() && !activated()) ||
        (!quorum() && !erasure() && (op == operation::PREPARE || op == operation::COMMIT ||
          (op == operation::REPAIR && request->migration_proof().empty()))))
        return finish(-ENOTSUP);
    if (fragment_write && !accepts_fragment(request->fragment(), op == operation::COMMIT ? request->length() :
        external ? external->size : request->data().size())) return finish(-EINVAL);
    auto name = native_key(id);
    if (op == operation::READ || verify_only)
        return read_object(std::move(name), id, request->epoch(), request->offset(), request->length(),
                           response, done, controller, verify_only);
    if (op == operation::STAT) {
        osd::immutable_record value;
        const auto rc = live_record(name, request->epoch(), &value, id);
        if (!rc) {
            response->set_size(value.size());
            if (erasure()) *response->mutable_fragment() = value.fragment();
        }
        return finish(rc);
    }
    if (!writes_payload && op != operation::COMMIT && op != operation::DELETE && op != operation::RECLAIM) return finish(-EINVAL);
    mutate(name, std::move(finish), [this, request, id, op, writes_payload, external = std::move(external)](const auto& key, completion complete) {
        if (op == operation::RECLAIM) return reclaim(key, *request, std::move(complete));
        if (!request->attempt_id().empty()) {
            const auto rc = reclaim_fence(attempt_key(key, request->attempt_id()));
            if (rc != -ENOENT) return complete(rc == 0 || rc == -ENODATA ? -ESTALE : rc);
        }
        if (writes_payload) return put_native(key, *request, op, external.get(), std::move(complete));
        if (op == operation::COMMIT) return commit_native(key, *request, std::move(complete));
        remove(key, std::move(complete), id);
    });
}

void pg::stop(completion done) {
    freeze();
    _stop = std::move(done);
    finish_stop();
}

void pg::seal(uint64_t epoch, completion done) {
    if (epoch != _config.epoch()) return done(-ESTALE);
    if (staging()) return done(-EAGAIN);
    if (_frozen) return done(-EIO);
    if (sealed()) return done(0);
    if (_seal) return done(-EBUSY);
    _seal = std::move(done);
    _seal_requested = true;
    if (_on_freeze) std::exchange(_on_freeze, {})();
    finish_seal();
}

void pg::finish_seal() {
    if (!_seal || _sealing_metadata || !_mutations.empty() || !_readers.empty() || _repair_active) return;
    if (_frozen) return std::exchange(_seal, {})(-EIO);
    auto next = _config;
    next.set_format(next.format() | sealed_config_bit);
    const auto value = next.SerializeAsString();
    const auto rc = spdk_blob_set_xattr(_config_blob, "immutable_config", value.data(), value.size());
    if (rc) return std::exchange(_seal, {})(rc);
    _sealing_metadata = true;
    auto complete = [self = shared_from_this(), next = std::move(next)](int rc) mutable {
        if (!rc) self->_config = std::move(next);
        self->_sealing_metadata = false;
        std::exchange(self->_seal, {})(rc);
        self->finish_stop();
    };
    sync_config_blob(std::move(complete));
}

void pg::finish_stop() {
    finish_seal();
    finish_retirement();
    if (_seal || _retire) return;
    if (!_stop || !_mutations.empty() || !_readers.empty() || _repair_active || _export_active ||
        _config_sync == config_sync::flushing || _persisting_migration) return;
    _objects.stop([self = shared_from_this(), done = std::exchange(_stop, {})](void*, int rc) mutable {
        if (rc) return done(rc);
        spdk_blob_close(self->_config_blob, [](void* arg, int result) {
            std::unique_ptr<completion> callback(static_cast<completion*>(arg));
            (*callback)(result);
        }, new completion(std::move(done)));
    }, nullptr);
}
}
