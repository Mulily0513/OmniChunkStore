// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "pg/types.h"
#include "pg.h"
#include "localstore/core/blob_manager.h"
#include "error.h"
#include "runtime/utils.h"
#include "observability/metrics.h"
#include "observability/tracing.h"
#include "transport/rpc/rpc_controller.h"
#include <openssl/evp.h>
#include <algorithm>
#include <chrono>
#include <cstring>
#include <optional>

namespace immutable {
using runtime::memory::dma_buffer;
namespace {
using clock = std::chrono::steady_clock;

uint64_t elapsed_us(clock::time_point started) {
    return std::chrono::duration_cast<std::chrono::microseconds>(clock::now() - started).count();
}

completion measured(const char* operation, const char* stage, completion done,
                    std::optional<uint64_t> bytes = std::nullopt) {
    return [operation, stage, bytes, started = clock::now(), done = std::move(done)](int rc) {
        const auto us = elapsed_us(started);
        observability::observe_stage(operation, stage, us, rc);
        if (bytes) observability::observe_object_stage(operation, stage, *bytes, us, rc);
        done(rc);
    };
}

const char* record_operation(osd::immutable_record::State state) {
    switch (state) {
    case osd::immutable_record::PREPARED: return "immutable_prepare";
    case osd::immutable_record::PUBLISHED: return "immutable_publish";
    case osd::immutable_record::DELETED: return "immutable_remove";
    default: return "immutable_record";
    }
}
}

pg::pg(int node, uint32_t shard, uint64_t pool, uint64_t id,
       spdk_blob* config_blob, osd::immutable_config config,
       object_store::container objects, std::shared_ptr<connect_cache> connections,
       std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool)
  : _node(node), _shard(shard), _pool(pool), _id(id), _config_blob(config_blob),
    _config(std::move(config)), _objects(global_blobstore(shard), global_io_channel(shard)),
    _connections(std::move(connections)), _payload_pool(std::move(payload_pool)) {
    _objects.set_pg(std::to_string(pool) + "." + std::to_string(id));
    _objects.load(std::move(objects));
}

int pg::status() const {
    if (_frozen) return -EAGAIN;
    return _node == primary() ? 0 : err::PG_NOT_LEADER;
}

bool pg::matches(const std::vector<::pg::osd_info_t>& members) const {
    if (members.size() != static_cast<size_t>(_config.members_size())) return false;
    for (size_t i = 0; i < members.size(); ++i)
        if (members[i].node_id != _config.members(i)) return false;
    return true;
}

std::string pg::digest(std::string_view data) {
    unsigned char hash[EVP_MAX_MD_SIZE];
    unsigned int size = 0;
    if (EVP_Digest(data.data(), data.size(), hash, &size, EVP_sha256(), nullptr) != 1)
        return {};
    return std::string(reinterpret_cast<char*>(hash), size);
}

int pg::record(const std::string& name, osd::immutable_record* out) const {
    std::string_view value;
    int rc = _objects.get_xattr(name, "immutable_record", value);
    if (rc) return rc == -ENODATA ? -EAGAIN : rc;
    if (value.size() > 4096 || !out->ParseFromArray(value.data(), value.size()) ||
        !osd::immutable_record_State_IsValid(out->state()) ||
        out->epoch() != _config.epoch() || out->size() > object_store::blob_size ||
        (out->state() != osd::immutable_record::DELETED && out->sha256().size() != 32))
        return -EILSEQ;
    return 0;
}

void pg::persist(const std::string& name, osd::immutable_record value, completion done) {
    auto encoded = value.SerializeAsString();
    _objects.set_xattr(name, "immutable_record", encoded,
        measured(record_operation(value.state()), "record_sync", std::move(done), value.size()));
}

void pg::prepare(const osd::immutable_replica_request& request, completion done) {
    const bool client_prepared = request.phase() == osd::immutable_replica_request::CLIENT_PREPARE;
    osd::immutable_record value;
    int rc = record(request.object_name(), &value);
    if (rc == 0) {
        if (value.state() == osd::immutable_record::DELETED) { done(-ESTALE); return; }
        if (value.client_prepared() != client_prepared &&
            !(client_prepared && value.state() == osd::immutable_record::PUBLISHED)) {
            done(-EINVAL); return;
        }
        done(value.sha256() == request.sha256() && value.size() == request.data().size()
             ? 0 : -EEXIST);
        return;
    }
    if (rc != -ENOENT && rc != -EAGAIN) { done(rc); return; }
    if (request.data().size() > object_store::blob_size) { done(-EINVAL); return; }
    const auto checksum_started = clock::now();
    rc = request.sha256() == digest(request.data()) ? 0 : -EINVAL;
    observability::observe_stage("immutable_prepare", "checksum", elapsed_us(checksum_started), rc);
    if (rc) { done(rc); return; }

    const auto buffer_started = clock::now();
    const size_t logical_size = std::max<size_t>(1, request.data().size());
    auto payload = _payload_pool ? _payload_pool->allocate(logical_size)
                                 : runtime::memory::dma_buffer{};
    if (!payload) {
        observability::observe_stage("immutable_prepare", "buffer_copy", elapsed_us(buffer_started), -ENOMEM);
        done(-EBUSY);
        return;
    }
    if (request.data().empty()) payload.data()[0] = '\0';
    else std::memcpy(payload.data(), request.data().data(), request.data().size());
    observability::observe_immutable_prepare_copy(request.data().size());
    const auto io_size = utils::align_up<size_t>(logical_size, object_store::unit_size);
    if (io_size > logical_size) std::memset(payload.data() + logical_size, 0, io_size - logical_size);
    observability::observe_stage("immutable_prepare", "buffer_copy", elapsed_us(buffer_started), 0);

    value.set_state(osd::immutable_record::PREPARED);
    value.set_client_prepared(client_prepared);
    value.set_sha256(request.sha256());
    value.set_size(request.data().size());
    value.set_epoch(_config.epoch());
    auto name = request.object_name();
    auto* data = payload.data();
    _objects.write_unpublished(name, data, logical_size,
      [self = shared_from_this(), name, value, payload = std::move(payload),
       started = clock::now(), done = std::move(done)](void*, int rc) mutable {
        // Pooled blobs defer name/size persistence to the PREPARED record.
        // The pool-miss path still includes normal create/open persistence.
        const auto us = elapsed_us(started);
        observability::observe_stage("immutable_prepare", "data_write", us, rc);
        observability::observe_object_stage("immutable_prepare", "data_write", value.size(), us, rc);
        payload = {}; // The async BlobStore write has completed; its DMA lease ends here.
        if (rc) { done(rc); return; }
        // Preserve the data-before-record durability order.
        storage_flush(self->_shard, measured("immutable_prepare", "data_flush",
          [self, name, value, done = std::move(done)](int rc) mutable {
          if (rc) { done(rc); return; }
          self->persist(name, value, [self, bytes = value.size(), done = std::move(done)](int rc) mutable {
            if (rc) { done(rc); return; }
            storage_flush(self->_shard, measured("immutable_prepare", "record_flush", std::move(done), bytes));
          });
        }, value.size()));
      }, nullptr);
}

void pg::reclaim(const std::string& name, completion done) {
    // Keep the durable tombstone and ID, but release its payload clusters.
    // A crash before resize simply leaves reclaimable space; never resurrects data.
    _objects.release_payload(name, [self = shared_from_this(), done = std::move(done)](int rc) mutable {
        if (rc) { done(rc); return; }
        storage_flush(self->_shard, std::move(done));
    });
}

void pg::repair_source(const osd::immutable_replica_request& request, completion done) {
    const auto target = request.repair_target();
    bool member = false;
    for (int node : _config.members()) {
        if (node == target) member = true;
    }
    if (!member || target == _node || !request.data().empty() || request.sha256().size() != 32 ||
        request.expected_size() > object_store::blob_size) { done(-EINVAL); return; }
    const auto& name = request.object_name();
    if (_replica_busy.contains(name)) { done(-EBUSY); return; }
    osd::immutable_record value;
    if (const int rc = record(name, &value)) { done(rc); return; }
    if (value.state() == osd::immutable_record::DELETED) { done(-ESTALE); return; }
    if (!value.client_prepared() && value.state() != osd::immutable_record::PUBLISHED) { done(-EINVAL); return; }
    const auto size = request.expected_size();
    if (value.sha256() != request.sha256() || value.size() != size) { done(-EEXIST); return; }
    const auto read_size = std::max<uint32_t>(size, 1);
    auto payload = _payload_pool ? _payload_pool->allocate(read_size) : runtime::memory::dma_buffer{};
    if (!payload) { done(-ENOMEM); return; }
    auto op = std::make_shared<osd::immutable_replica_request>(request);
    op->set_phase(osd::immutable_replica_request::CLIENT_PREPARE);
    op->clear_repair_target();
    ++_readers[name];
    auto* data = payload.data();
    _objects.read(name, 0, data, read_size,
      [self = shared_from_this(), op, payload = std::move(payload), target, size, done = std::move(done)](void*, int rc) mutable {
        auto reader = self->_readers.find(op->object_name());
        if (--reader->second == 0) self->_readers.erase(reader);
        if (!rc && pg::digest(std::string_view(payload.data(), size)) != op->sha256()) rc = -EILSEQ;
        if (rc) { done(rc); return; }
        op->set_data(payload.data(), size);
        self->send(target, op, std::move(done));
      }, nullptr);
}

void pg::replica(const osd::immutable_replica_request* request, completion done) {
    if (const int rc = replica_status(_frozen, _config, *request)) { done(rc); return; }
    if (request->object_name().empty() || request->object_name().size() > 4096 ||
        !osd::immutable_replica_request_Phase_IsValid(request->phase())) { done(-EINVAL); return; }
    auto name = request->object_name();
    if (request->phase() == osd::immutable_replica_request::REPAIR_SOURCE) {
        repair_source(*request, std::move(done)); return;
    }
    if (request->phase() == osd::immutable_replica_request::VERIFY) {
        if (_replica_busy.contains(name)) { done(-EBUSY); return; }
        if (!request->data().empty() || request->sha256().size() != 32 ||
            request->expected_size() > object_store::blob_size) { done(-EINVAL); return; }
        osd::immutable_record value;
        if (const int rc = record(name, &value)) { done(rc); return; }
        if (value.state() == osd::immutable_record::DELETED) { done(-ESTALE); return; }
        if (!value.client_prepared() && value.state() != osd::immutable_record::PUBLISHED) {
            done(-EINVAL); return;
        }
        if (value.sha256() != request->sha256() || value.size() != request->expected_size()) {
            done(-EEXIST); return;
        }
        done(0);
        return;
    }
    if (_readers.contains(name)) { done(-EBUSY); return; }
    if (!_replica_busy.insert(name).second) { done(-EBUSY); return; }
    auto finish = [self = shared_from_this(), name, done = std::move(done)](int rc, bool mutation = true) {
        self->_replica_busy.erase(name);
        if (mutation && rc && rc != -EEXIST && rc != -ESTALE && rc != -EINVAL && rc != -EBUSY)
            self->freeze(); // A failed metadata sync can leave dirty in-memory state.
        done(rc);
    };
    if (request->phase() == osd::immutable_replica_request::PREPARE ||
        request->phase() == osd::immutable_replica_request::CLIENT_PREPARE) {
        prepare(*request, std::move(finish)); return;
    }
    osd::immutable_record value;
    auto rc = record(name, &value);
    const bool client_publish = request->phase() == osd::immutable_replica_request::CLIENT_PUBLISH;
    if (request->phase() == osd::immutable_replica_request::PUBLISH || client_publish) {
        if (rc) { finish(rc, rc != -ENOENT && rc != -EAGAIN); return; }
        if (value.state() == osd::immutable_record::DELETED) { finish(-ESTALE); return; }
        const bool legacy_published = client_publish && value.state() == osd::immutable_record::PUBLISHED;
        if ((value.client_prepared() != client_publish && !legacy_published) ||
            (client_publish && value.size() != request->expected_size())) {
            finish(-EINVAL); return;
        }
        if (value.sha256() != request->sha256()) { finish(-EEXIST); return; }
        if (value.state() == osd::immutable_record::PUBLISHED) { finish(0); return; }
        value.set_state(osd::immutable_record::PUBLISHED);
    } else {
        if (rc != 0 && rc != -ENOENT && rc != -EAGAIN) { finish(rc); return; }
        if (rc == 0 && value.state() == osd::immutable_record::DELETED) {
            reclaim(name, std::move(finish)); return;
        }
        value.set_state(osd::immutable_record::DELETED);
        value.set_epoch(_config.epoch());
        if (rc == -ENOENT) {
            // Persist even deletion of an absent ID: delayed retries must not resurrect it.
            osd::immutable_replica_request empty;
            empty.set_object_name(name);
            empty.set_sha256(digest(""));
            prepare(empty, [self = shared_from_this(), name, value,
                            finish = std::move(finish)](int rc) mutable {
                if (rc) { finish(rc); return; }
                self->persist(name, value, [self, name, finish = std::move(finish)](int rc) mutable {
                    if (rc) { finish(rc); return; }
                    storage_flush(self->_shard, [self, name, finish = std::move(finish)](int rc) mutable {
                        if (rc) { finish(rc); return; }
                        self->reclaim(name, std::move(finish));
                    });
                });
            });
            return;
        }
    }
    persist(name, value, [self = shared_from_this(), name, value,
                        finish = std::move(finish)](int rc) mutable {
        if (rc) { finish(rc); return; }
        storage_flush(self->_shard, [self, name, value, finish = std::move(finish)](int rc) mutable {
            if (rc) { finish(rc); return; }
            if (value.state() == osd::immutable_record::DELETED)
                self->reclaim(name, std::move(finish));
            else finish(0);
        });
    });
}

int replica_status(bool frozen, const osd::immutable_config& config,
                   const osd::immutable_replica_request& request) {
    // -ESTALE is exposed as ErrDeleted by the SDK and must only describe a
    // durable per-Chunk tombstone. A frozen PG (e.g. after ENOSPC), outdated
    // epoch or wrong Primary must reject the request without claiming deletion.
    return frozen || config.members_size() == 0 || request.epoch() != config.epoch() ||
           request.primary() != config.members(0) ? -EAGAIN : 0;
}

void pg::put(const osd::put_request* request, osd::write_reply* response,
             google::protobuf::Closure* done) {
    auto name = request->object_name();
    int rc = status();
    if (!rc && (name.empty() || name.size() > 4096 || request->data().size() > object_store::blob_size))
        rc = -EINVAL;
    if (!rc && (_readers.contains(name) || !_busy.insert(name).second)) rc = -EBUSY;
    if (rc) { response->set_state(rc); done->Run(); return; }
    auto span = std::make_shared<observability::tracing::Span>(
        observability::tracing::start_server_span("immutable.put", request->traceparent()));
    osd::immutable_replica_request op;
    op.set_object_name(name);
    op.set_data(request->data());
    op.set_sha256(digest(request->data()));
    op.set_phase(osd::immutable_replica_request::PREPARE);
    op.set_traceparent(request->traceparent());
    // The continuation needs only the identity/hash, not another complete
    // payload. Move the PREPARE request into fanout and keep a small PUBLISH.
    osd::immutable_replica_request publish;
    publish.set_object_name(name);
    publish.set_sha256(op.sha256());
    publish.set_traceparent(op.traceparent());
    publish.set_phase(osd::immutable_replica_request::PUBLISH);
    replicate(std::move(op), [self = shared_from_this(), publish = std::move(publish), response, done, span](int rc) mutable {
        auto finish = [self, name = publish.object_name(), response, done, span](int rc) {
            self->_busy.erase(name); response->set_state(rc); span->set_error(rc); span->end(); done->Run();
        };
        if (rc) { finish(rc); return; }
        self->replicate(std::move(publish), std::move(finish));
    });
}

void pg::remove(const osd::delete_request* request, osd::delete_reply* response,
                google::protobuf::Closure* done) {
    int rc = status();
    auto name = request->object_name();
    if (!rc && (name.empty() || name.size() > 4096)) rc = -EINVAL;
    if (!rc && (_readers.contains(name) || !_busy.insert(name).second)) rc = -EBUSY;
    if (rc) { response->set_state(rc); done->Run(); return; }
    osd::immutable_replica_request op;
    op.set_object_name(name);
    op.set_phase(osd::immutable_replica_request::REMOVE);
    op.set_traceparent(request->traceparent());
    replicate(std::move(op), [self = shared_from_this(), name, response, done](int rc) {
        self->_busy.erase(name); response->set_state(rc); done->Run();
    });
}

int pg::stat(const std::string& name, uint32_t* size) const {
    if (_frozen) return -EAGAIN;
    const bool secondary = _node != primary();
    if (_busy.contains(name) || _replica_busy.contains(name)) return -EAGAIN;
    osd::immutable_record value;
    const int rc = record(name, &value);
    if (secondary && (rc || !value.client_prepared())) return err::PG_NOT_LEADER;
    if (rc) return rc;
    if (value.state() == osd::immutable_record::DELETED) return -ENOENT;
    if (value.state() != osd::immutable_record::PUBLISHED) return -EAGAIN;
    *size = value.size();
    return 0;
}

void pg::read(const osd::read_request* request, osd::read_reply* response,
              google::protobuf::Closure* done, google::protobuf::RpcController* controller) {
    uint32_t size = 0;
    int rc = stat(request->object_name(), &size);
    if (rc) { response->set_state(rc); done->Run(); return; }
    if (request->offset() >= size || request->length() == 0) {
        response->set_state(0); done->Run(); return;
    }
    const auto allocation_started = std::chrono::steady_clock::now();
    auto payload = _payload_pool ? _payload_pool->allocate(std::max<uint32_t>(size, 1))
                                 : runtime::memory::dma_buffer{};
    const auto allocation_us = elapsed_us(allocation_started);
    observability::observe_stage("read", "buffer_allocate", allocation_us, payload ? 0 : -ENOMEM);
    observability::observe_object_stage("read", "buffer_allocate", size,
        allocation_us, payload ? 0 : -ENOMEM);
    if (!payload) { response->set_state(-ENOMEM); done->Run(); return; }

    ++_readers[request->object_name()];
    auto* data = payload.data();
    _objects.read(request->object_name(), 0, data, std::max<uint32_t>(size, 1),
      [self = shared_from_this(), request, response, done, payload = std::move(payload), size, controller](void*, int rc) mutable {
        std::shared_ptr<dma_buffer> owner;
        osd::immutable_record value;
        if (!rc) rc = self->record(request->object_name(), &value);
        if (!rc) {
            const auto checksum_started = std::chrono::steady_clock::now();
            if (pg::digest(std::string_view(payload.data(), size)) != value.sha256()) rc = -EILSEQ;
            const auto checksum_us = elapsed_us(checksum_started);
            observability::observe_stage("read", "checksum", checksum_us, rc);
            observability::observe_object_stage("read", "checksum", size, checksum_us, rc);
        }
        if (!rc) {
            const auto copy_started = clock::now();
            const auto returned_bytes = std::min<uint64_t>(request->length(), size - request->offset());
            auto* transport = dynamic_cast<msg::rpc_controller*>(controller);
            bool handed_off = false;
            if (transport && returned_bytes >= 1024 * 1024) {
                try {
                    owner = std::make_shared<dma_buffer>(payload);
                } catch (...) {
                    owner.reset();
                }
                if (owner) {
                    handed_off = transport->attach_payload(msg::rpc_controller::direction::response, *response,
                      {osd::read_reply::kDataFieldNumber,
                       std::shared_ptr<const char>(owner, owner->data() + request->offset()), returned_bytes});
                }
            }
            if (!handed_off)
                response->set_data(payload.data() + request->offset(), returned_bytes);
            const auto copy_us = elapsed_us(copy_started);
            const auto* stage = handed_off ? "response_handoff" : "response_copy";
            observability::observe_stage("read", stage, copy_us, 0);
            observability::observe_object_stage("read", stage, returned_bytes, copy_us, 0);
        }
        auto reader = self->_readers.find(request->object_name());
        if (--reader->second == 0) self->_readers.erase(reader);
        response->set_state(rc);
        done->Run();
      }, nullptr);
}

int pg::list(const std::string& prefix, const std::string& marker, uint32_t limit,
             std::vector<object_store::object_info>* entries, bool* more) const {
    int rc = status();
    if (rc) return rc;
    if (!limit) return -EINVAL;
    rc = _objects.visit_names([&](const std::string& name) {
        if (!name.starts_with(prefix) || name <= marker) return 0;
        if (_busy.contains(name) || _replica_busy.contains(name)) return -EAGAIN;
        osd::immutable_record value;
        const auto result = record(name, &value);
        if (result == -ENOENT) return 0;
        if (result) return result;
        if (value.state() != osd::immutable_record::PUBLISHED) return 0;
        entries->push_back({name, value.size()});
        return 0;
    });
    if (rc) return rc;
    std::sort(entries->begin(), entries->end(), [](const auto& a, const auto& b) {
        return a.object_name < b.object_name;
    });
    *more = entries->size() > limit;
    if (*more) entries->resize(limit);
    return 0;
}

void pg::stop(completion done) {
    freeze();
    _objects.stop([self = shared_from_this(), done = std::move(done)](void*, int rc) mutable {
        if (rc) { done(rc); return; }
        auto* callback = new completion(std::move(done));
        spdk_blob_close(self->_config_blob, [](void* arg, int rc) {
            std::unique_ptr<completion> callback(static_cast<completion*>(arg)); (*callback)(rc);
        }, callback);
    }, nullptr);
}
}
