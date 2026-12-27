#include "pg.h"

#include <cstring>
#include <endian.h>

namespace immutable {
int pg::export_status(uint64_t epoch) const {
    if (epoch != _config.epoch()) return -ESTALE;
    if (!sealed() || _frozen) return -EAGAIN;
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
          if (!rc && self->_frozen) rc = -EAGAIN;
          if (rc) done(rc, {});
          else {
              entry.payload = std::move(payload);
              done(0, std::move(entry));
          }
          self->finish_stop();
      });
}
}
