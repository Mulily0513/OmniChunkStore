#include "transfer.h"
#include "migration.h"

#include <algorithm>
#include <limits>

namespace immutable::migration {
transfer::transfer(osd::immutable_config config, std::vector<source> sources, std::shared_ptr<pg> target)
  : _config(std::move(config)), _sources(std::move(sources)), _target(std::move(target)) {
    if (!_target || _sources.empty() || _sources.size() > _pieces.size() ||
        _sources.size() != static_cast<size_t>(_config.members_size()) ||
        !(_config.format() & sealed_config_bit) || !valid_config(_config, _config.members(0)) ||
        std::any_of(_sources.begin(), _sources.end(), [](const auto& peer) { return !peer.key || !peer.read; }))
        _error = -EINVAL;
    else _error = _target->staging_status(_config);
}

void transfer::step(step_complete done) {
    if (_active) return done(-EBUSY, false);
    if (_error || _sweep == sweep::complete) return done(_error, !_error);
    _active = true;
    if (!_chunk) return scan(std::move(done));
    if (_read_source < _sources.size()) return read(std::move(done));
    install(std::move(done));
}

void transfer::scan(step_complete done) {
    _sources[_scan_source].key(_sweep, _ordinal,
      [self = shared_from_this(), done = std::move(done)](int rc, std::optional<pg::export_key> entry) mutable {
        if (rc) return self->finish(rc, std::move(done));
        if (!entry) {
            self->_ordinal = 0;
            if (++self->_scan_source == self->_sources.size()) {
                self->_scan_source = 0;
                if (self->_sweep == sweep::records) {
                    if (const auto rc = self->_target->staging_status(self->_config))
                        return self->finish(rc, std::move(done));
                    if (self->_target->_staging_unflushed) return self->finish(-EBUSY, std::move(done));
                    self->_sweep = sweep::complete;
                } else self->_sweep = sweep::records;
            }
            return self->finish(0, std::move(done));
        }
        using kind = pg::export_key::kind;
        if (!entry->id || self->_ordinal == std::numeric_limits<uint64_t>::max() ||
            (entry->type != kind::no_record && entry->type != kind::record && entry->type != kind::reclaim) ||
            (entry->type == kind::reclaim ? entry->reclaimed_attempt.size() != attempt_id_size :
                                           !entry->reclaimed_attempt.empty()))
            return self->finish(-EILSEQ, std::move(done));
        ++self->_ordinal;
        if (self->_sweep == sweep::fences && entry->type == kind::reclaim) {
            return self->_target->install_staged_reclaim(entry->id, entry->reclaimed_attempt,
              [self, done = std::move(done)](int rc) mutable { self->finish(rc, std::move(done)); });
        }
        if (self->_sweep == sweep::records && entry->type == kind::record) self->_chunk = entry->id;
        self->finish(0, std::move(done));
      });
}

void transfer::read(step_complete done) {
    _sources[_read_source].read(_chunk,
      [self = shared_from_this(), done = std::move(done)](int rc, std::optional<piece> result) mutable {
        if (rc) return self->finish(rc, std::move(done));
        if (result) {
            if (result->record.chunk_id() != self->_chunk || result->record.epoch() != self->_config.epoch() ||
                result->payload.size() != result->record.size() || result->payload.size() > checksum::max_size)
                return self->finish(-EILSEQ, std::move(done));
        } else if (self->_read_source == self->_scan_source) {
            return self->finish(-ESTALE, std::move(done));
        }
        self->_pieces[self->_read_source++] = std::move(result);
        self->finish(0, std::move(done));
      });
}

void transfer::install(step_complete done) {
    std::array<source_record, erasure::max_slots> records;
    for (size_t slot = 0; slot < _sources.size(); ++slot) {
        const auto& piece = _pieces[slot];
        records[slot] = {_config.members(slot), piece ? &piece->record : nullptr,
                         piece ? std::string_view(piece->payload) : std::string_view{}};
    }
    _target->install_staged_chunk(_config, _chunk, std::span(records).first(_sources.size()),
      [self = shared_from_this(), done = std::move(done)](int rc) mutable {
          self->_chunk = 0;
          self->_read_source = 0;
          self->_pieces = {};
          self->finish(rc, std::move(done));
      });
}

void transfer::finish(int rc, step_complete done) {
    if (rc) {
        _error = rc;
        _pieces = {};
    }
    _active = false;
    done(rc, !rc && _sweep == sweep::complete);
}
}
