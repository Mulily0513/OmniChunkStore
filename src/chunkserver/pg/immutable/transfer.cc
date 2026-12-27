#include "transfer.h"
#include "migration.h"
#include "transport/rpc/rpc_controller.h"

#include <algorithm>
#include <limits>

namespace immutable::migration {
namespace {
using request = osd::migration_read_request;
using reply = osd::migration_read_reply;

struct migration_rpc : google::protobuf::Closure {
    using complete = std::function<void(int, reply&)>;

    migration_rpc(std::shared_ptr<google::protobuf::RpcChannel> channel, request input, complete done)
      : channel(std::move(channel)), input(std::move(input)), done(std::move(done)) {}

    void start() {
        osd::internal_rpc_service_osd_Stub service(channel.get());
        service.process_migration_read(&controller, &input, &output, this);
    }

    void Run() override {
        const std::unique_ptr<migration_rpc> keep(this);
        done(controller.Failed() ? -EIO : output.state(), output);
    }

    std::shared_ptr<google::protobuf::RpcChannel> channel;
    request input;
    complete done;
    msg::rpc_controller controller;
    reply output;
};

bool empty_end(const reply& response) {
    return response.kind() == reply::END && !response.chunk_id() && !response.has_record() &&
           response.reclaimed_attempt().empty() && response.payload().empty();
}
}

transfer::source remote_source(std::shared_ptr<google::protobuf::RpcChannel> channel, request route) {
    if (!channel) return {};
    return peer_source([channel = std::move(channel)](request input, migration_rpc::complete done) {
        (new migration_rpc(channel, std::move(input), std::move(done)))->start();
    }, std::move(route));
}

transfer::source peer_source(migration_send send, request route) {
    if (!send || route.replay().size() != 16 || route.permit().size() != 32) return {};
    return {
        .key = [send, route](transfer::sweep pass, uint64_t ordinal, transfer::source::key_complete done) {
            if (pass == transfer::sweep::complete) return done(-EINVAL, {});
            auto input = route;
            input.set_operation(pass == transfer::sweep::fences ? request::FENCES : request::KEYS);
            input.set_ordinal(ordinal);
            input.clear_chunk_id();
            send(std::move(input), [done = std::move(done)](int rc, reply& output) {
                if (rc || empty_end(output)) return done(rc, {});
                if (output.has_record() || !output.payload().empty()) return done(-EILSEQ, {});
                using kind = pg::export_key::kind;
                pg::export_key entry{.id = output.chunk_id(), .reclaimed_attempt = std::move(*output.mutable_reclaimed_attempt())};
                switch (output.kind()) {
                case reply::UNUSED: entry.type = kind::no_record; break;
                case reply::RECORD: entry.type = kind::record; break;
                case reply::FENCE: entry.type = kind::reclaim; break;
                default: return done(-EILSEQ, {});
                }
                done(0, std::move(entry));
            });
        },
        .read = [send = std::move(send), route = std::move(route)](ChunkID id, transfer::source::read_complete done) {
            auto input = route;
            input.set_operation(request::CHUNK);
            input.set_chunk_id(id);
            input.clear_ordinal();
            send(std::move(input), [id, done = std::move(done)](int rc, reply& output) {
                if (rc || empty_end(output)) return done(rc, {});
                if (output.kind() != reply::RECORD || output.chunk_id() != id || !output.has_record() ||
                    !output.reclaimed_attempt().empty()) return done(-EILSEQ, {});
                transfer::piece result;
                result.record.Swap(output.mutable_record());
                result.payload = std::move(*output.mutable_payload());
                done(0, std::move(result));
            });
        },
    };
}

transfer::transfer(osd::immutable_config config, std::vector<source> sources, std::shared_ptr<pg> target, std::string permit)
  : _config(std::move(config)), _sources(std::move(sources)), _target(std::move(target)), _permit(std::move(permit)) {
    if (!_target || _sources.empty() || _sources.size() > _pieces.size() ||
        _sources.size() != static_cast<size_t>(_config.members_size()) ||
        !(_config.format() & sealed_config_bit) || !valid_config(_config, _config.members(0)) ||
        std::any_of(_sources.begin(), _sources.end(), [](const auto& peer) { return !peer.key || !peer.read; }))
        _error = -EINVAL;
    else {
        const auto result = _target->migration_completion(_config, _permit);
        if (!result) _sweep = sweep::complete;
        else if (result != -ENOENT) _error = result;
    }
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
                    return self->_target->persist_migration_completion(self->_config, self->_permit,
                      [self, done = std::move(done)](int rc) mutable {
                          if (!rc) self->_sweep = sweep::complete;
                          self->finish(rc, std::move(done));
                      });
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
