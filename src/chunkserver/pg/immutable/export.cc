#include "pg.h"

#include <cstring>
#include <endian.h>
#include <limits>
#include <openssl/crypto.h>

namespace immutable {
int pg::export_status(uint64_t epoch) const {
    if (epoch != _config.epoch()) return -ESTALE;
    if (!sealed() || _frozen || !_retirement_pending.empty() || !_retirement_proof.empty()) return -EAGAIN;
    return 0;
}

int pg::begin_export(uint64_t epoch, std::shared_ptr<export_scan>& scan) {
    if (const auto rc = export_status(epoch)) return rc;
    scan.reset(new export_scan(weak_from_this(), _objects.objects_begin()));
    return 0;
}

int pg::inspect_export_key(const std::string& key, export_entry& entry) const {
    if (key.size() != sizeof(ChunkID) && key.size() != reclaim_key_size) return -EILSEQ;
    std::memcpy(&entry.id, key.data(), sizeof(entry.id));
    entry.id = be64toh(entry.id);
    if (!entry.id) return -EILSEQ;
    if (key.size() == reclaim_key_size) {
        const auto rc = reclaim_fence(key);
        if (rc && rc != -ENODATA) return rc;
        entry.type = export_key::kind::reclaim;
        entry.reclaimed_attempt = key.substr(sizeof(ChunkID));
    } else {
        const auto rc = record(key, &entry.record, entry.id);
        if (rc && rc != -ENODATA) return rc;
        if (!rc) entry.type = export_key::kind::record;
    }
    return 0;
}

int pg::next_export_key(const std::shared_ptr<export_scan>& scan, std::optional<export_key>& result) {
    result.reset();
    if (!scan || scan->_owner.lock().get() != this) return -ESTALE;
    if (const auto rc = export_status(_config.epoch())) return rc;
    if (_export_active) return -EBUSY;
    if (scan->_cursor == _objects.objects_end()) return 0;
    export_entry entry;
    if (const auto rc = inspect_export_key(scan->_cursor->first, entry)) return rc;
    ++scan->_cursor;
    result.emplace(std::move(static_cast<export_key&>(entry)));
    return 0;
}

void pg::next_export(std::shared_ptr<export_scan> scan, export_complete done) {
    if (!scan || scan->_owner.lock().get() != this) return done(-ESTALE, {});
    if (const auto rc = export_status(_config.epoch())) return done(rc, {});
    if (_export_active) return done(-EBUSY, {});
    if (scan->_cursor == _objects.objects_end()) return done(0, {});
    const auto& key = scan->_cursor->first;
    export_entry entry;
    if (const auto rc = inspect_export_key(key, entry)) return done(rc, {});
    read_export_entry(key, std::move(entry), [scan, done = std::move(done)](int rc, std::optional<export_entry> entry) {
        if (!rc) ++scan->_cursor;
        done(rc, std::move(entry));
    });
}

void pg::read_export_chunk(uint64_t epoch, ChunkID id, export_complete done) {
    if (const auto rc = export_status(epoch)) return done(rc, {});
    if (!id) return done(-EINVAL, {});
    if (_export_active) return done(-EBUSY, {});
    const auto key = native_key(id);
    export_entry entry;
    const auto rc = inspect_export_key(key, entry);
    if (rc == -ENOENT || (!rc && entry.type == export_key::kind::no_record)) return done(0, {});
    if (rc) return done(rc, {});
    read_export_entry(key, std::move(entry), std::move(done));
}

void pg::read_export_entry(const std::string& key, export_entry entry, export_complete done) {
    if (entry.type != export_key::kind::record || !entry.record.size()) return done(0, std::move(entry));
    _export_active = true;
    auto value = entry.record;
    const auto range = checksum::cover(value.size(), 0, value.size());
    read_verified(key, std::move(value), range,
      [self = shared_from_this(), entry = std::move(entry), done = std::move(done)]
      (int rc, dma_buffer payload) mutable {
          self->_export_active = false;
          if (!rc) rc = self->export_status(self->_config.epoch());
          if (rc) done(rc, {});
          else {
              entry.payload = std::move(payload);
              done(0, std::move(entry));
          }
          self->finish_stop();
      });
}

int pg::authorize_export(uint64_t source_epoch, uint64_t target_epoch, std::span<const int32_t> targets,
                         std::string_view permit) {
    if (const auto rc = export_status(source_epoch)) return rc;
    if (target_epoch <= source_epoch || target_epoch - source_epoch != 1 || permit.size() != 32 ||
        targets.size() != static_cast<size_t>(members().size())) return -EINVAL;
    std::set<int32_t> authorized;
    for (const auto id : targets)
        if (id <= 0 || !authorized.insert(id).second) return -EINVAL;
    if (!_export_permit.empty()) {
        if (CRYPTO_memcmp(permit.data(), _export_permit.data(), permit.size()) ||
            !std::equal(targets.begin(), targets.end(), _export_order.begin(), _export_order.end()))
            return -ESTALE;
        return 0;
    }
    _export_permit.assign(permit);
    _export_order.assign(targets.begin(), targets.end());
    for (const auto id : targets) _export_targets.try_emplace(id);
    return 0;
}

void pg::migration_read(const osd::migration_read_request& request, osd::migration_read_reply& response,
                        completion done) {
    using operation = osd::migration_read_request;
    using reply = osd::migration_read_reply;
    if (const auto rc = export_status(request.source_epoch())) return done(rc);
    if (request.source_osd() != _node || request.shard_id() != _shard ||
        request.target_epoch() <= request.source_epoch() || request.target_epoch() - request.source_epoch() != 1)
        return done(-ESTALE);
    const auto target = _export_targets.find(request.target_osd());
    if (target == _export_targets.end() || request.permit().size() != 32 || _export_permit.size() != 32 ||
        CRYPTO_memcmp(request.permit().data(), _export_permit.data(), _export_permit.size())) return done(-EACCES);
    if (request.replay().size() != 16 || _export_active) return done(request.replay().size() != 16 ? -EINVAL : -EBUSY);
    auto& replay = target->second;
    if (request.operation() == operation::CHUNK) {
        if (!request.chunk_id() || request.ordinal()) return done(-EINVAL);
        if (replay.token != request.replay() ||
            (replay.pass != operation::KEYS && !(replay.pass == operation::FENCES && replay.ended)))
            return done(-ESTALE);
        return read_export_chunk(request.source_epoch(), request.chunk_id(),
          [&response, done = std::move(done)](int rc, std::optional<export_entry> entry) {
              if (rc || !entry) return done(rc);
              response.set_kind(reply::RECORD);
              response.set_chunk_id(entry->id);
              response.mutable_record()->Swap(&entry->record);
              if (entry->payload) response.set_payload(entry->payload.data(), response.record().size());
              done(0);
          });
    }
    if ((request.operation() != operation::FENCES && request.operation() != operation::KEYS) || request.chunk_id())
        return done(-EINVAL);
    const bool start = request.ordinal() == 0;
    if (start && request.operation() == operation::FENCES && replay.token != request.replay()) {
        replay = {.token = request.replay(), .pass = operation::FENCES, .cursor = {}};
    } else if (start && request.operation() == operation::KEYS && replay.token == request.replay() &&
               replay.pass == operation::FENCES && replay.ended) {
        replay = {.token = request.replay(), .pass = operation::KEYS, .cursor = {}};
    }
    if (replay.token != request.replay() || replay.pass != request.operation() || replay.ended ||
        replay.ordinal != request.ordinal()) return done(-ESTALE);
    if (replay.ordinal == std::numeric_limits<uint64_t>::max()) return done(-EOVERFLOW);
    if (!replay.cursor) {
        if (const auto rc = begin_export(request.source_epoch(), replay.cursor)) return done(rc);
    }
    std::optional<export_key> entry;
    if (const auto rc = next_export_key(replay.cursor, entry)) return done(rc);
    ++replay.ordinal;
    if (!entry) {
        replay.ended = true;
        replay.cursor.reset();
        return done(0);
    }
    response.set_chunk_id(entry->id);
    switch (entry->type) {
    case export_key::kind::no_record: response.set_kind(reply::UNUSED); break;
    case export_key::kind::record: response.set_kind(reply::RECORD); break;
    case export_key::kind::reclaim:
        response.set_kind(reply::FENCE);
        response.set_reclaimed_attempt(std::move(entry->reclaimed_attempt));
        break;
    }
    done(0);
}
}
