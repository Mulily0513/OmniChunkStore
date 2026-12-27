#include "pg.h"

#include <cstring>
#include <endian.h>

namespace immutable {
int pg::begin_export(uint64_t epoch, std::shared_ptr<export_scan>& scan) {
    if (epoch != _config.epoch()) return -ESTALE;
    if (!sealed() || _frozen) return -EAGAIN;
    scan.reset(new export_scan(weak_from_this(), _objects.objects_begin()));
    return 0;
}

void pg::next_export(std::shared_ptr<export_scan> scan, export_complete done) {
    if (!scan || scan->_owner.lock().get() != this) return done(-ESTALE, {});
    if (!sealed() || _frozen) return done(-EAGAIN, {});
    if (_export_active) return done(-EBUSY, {});
    if (scan->_cursor == _objects.objects_end()) return done(0, {});

    const auto& key = scan->_cursor->first;
    if (key.size() != sizeof(ChunkID) && key.size() != reclaim_key_size) return done(-EILSEQ, {});
    export_entry entry;
    std::memcpy(&entry.id, key.data(), sizeof(entry.id));
    entry.id = be64toh(entry.id);
    if (!entry.id) return done(-EILSEQ, {});
    if (key.size() == reclaim_key_size) {
        const auto rc = reclaim_fence(key);
        if (rc && rc != -ENODATA) return done(rc, {});
        if (!rc) {
            entry.type = export_entry::kind::reclaim;
            entry.reclaimed_attempt = key.substr(sizeof(ChunkID));
        }
    } else {
        const auto rc = record(key, &entry.record, entry.id);
        if (rc && rc != -ENODATA) return done(rc, {});
        if (!rc) entry.type = export_entry::kind::record;
    }
    if (entry.type != export_entry::kind::record || !entry.record.size()) {
        ++scan->_cursor;
        return done(0, std::move(entry));
    }

    _export_active = true;
    auto value = entry.record;
    const auto range = checksum::cover(value.size(), 0, value.size());
    read_verified(key, std::move(value), range,
      [self = shared_from_this(), scan = std::move(scan), entry = std::move(entry), done = std::move(done)]
      (int rc, dma_buffer payload) mutable {
          self->_export_active = false;
          if (!rc && self->_frozen) rc = -EAGAIN;
          if (rc) done(rc, {});
          else {
              ++scan->_cursor;
              entry.payload = std::move(payload);
              done(0, std::move(entry));
          }
          self->finish_stop();
      });
}
}
