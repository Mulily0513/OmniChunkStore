#include "pg.h"
#include "localstore/core/blob_manager.h"
#include "runtime/utils.h"
#include "transport/rpc/rpc_controller.h"

#include <openssl/evp.h>
#include <algorithm>
#include <cstring>

namespace immutable {
pg::pg(int node, uint32_t shard, uint64_t pool, uint64_t id, spdk_blob* config_blob,
       osd::immutable_config config, object_store::container objects,
       std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool)
  : _node(node), _shard(shard), _config_blob(config_blob), _config(std::move(config)),
    _objects(global_blobstore(shard), global_io_channel(shard)), _payload_pool(std::move(payload_pool)) {
    _objects.set_pg(std::to_string(pool) + "." + std::to_string(id));
    _objects.load(std::move(objects));
}

int pg::status(uint64_t epoch) const {
    return _frozen || epoch != _config.epoch() ? -EAGAIN : 0;
}

bool pg::matches(const std::vector<::pg::osd_info_t>& members) const {
    if (members.size() != replica_count) return false;
    std::set<int> nodes;
    for (const auto& member : members) nodes.insert(member.node_id);
    return nodes == std::set<int>(_config.members().begin(), _config.members().end());
}

std::string pg::digest(std::string_view data) {
    unsigned char hash[EVP_MAX_MD_SIZE];
    unsigned int size = 0;
    if (EVP_Digest(data.data(), data.size(), hash, &size, EVP_sha256(), nullptr) != 1) return {};
    return std::string(reinterpret_cast<char*>(hash), size);
}

int pg::record(const std::string& name, osd::immutable_record* out) const {
    std::string_view value;
    const auto rc = _objects.get_xattr(name, "immutable_record", value);
    if (rc) return rc;
    if (value.size() > 4096 || !out->ParseFromArray(value.data(), value.size()) ||
        out->epoch() != _config.epoch()) return -EILSEQ;
    if (out->state() == osd::immutable_record::DELETED)
        return out->size() == 0 && out->sha256().empty() ? 0 : -EILSEQ;
    return out->state() == osd::immutable_record::LIVE && out->sha256().size() == 32 &&
        out->size() <= object_store::blob_size ? 0 : -EILSEQ;
}

void pg::persist(const std::string& name, const osd::immutable_record& record, completion done) {
    _objects.set_xattr(name, "immutable_record", record.SerializeAsString(),
      [self = shared_from_this(), done = std::move(done)](int rc) mutable {
          if (rc) {
              self->freeze();
              return done(rc);
          }
          storage_flush(self->_shard, [self, done = std::move(done)](int rc) {
              if (rc) self->freeze();
              done(rc);
          });
      });
}

void pg::write_payload(const std::string& name, std::string_view data, completion done) {
    const auto logical_size = std::max<size_t>(1, data.size());
    auto payload = _payload_pool->allocate(logical_size);
    if (!payload) return done(-EBUSY);
    if (!data.empty()) std::memcpy(payload.data(), data.data(), data.size());
    const auto io_size = utils::align_up<size_t>(logical_size, object_store::unit_size);
    if (io_size > data.size()) std::memset(payload.data() + data.size(), 0, io_size - data.size());
    auto* bytes = payload.data();
    _objects.write_staged(name, bytes, logical_size,
      [self = shared_from_this(), payload = std::move(payload), done = std::move(done)](void*, int rc) mutable {
          payload = {};
          if (rc) return done(rc);
          storage_flush(self->_shard, std::move(done));
      }, nullptr);
}

void pg::verify(const std::string& name, const osd::immutable_record& value,
                std::function<void(int, dma_buffer)> done) {
    auto payload = _payload_pool->allocate(std::max<uint32_t>(value.size(), 1));
    if (!payload) return done(-EBUSY, {});
    auto* bytes = payload.data();
    _objects.read(name, 0, bytes, std::max<uint32_t>(value.size(), 1),
      [value, payload = std::move(payload), done = std::move(done)](void*, int rc) mutable {
          if (!rc && digest({payload.data(), value.size()}) != value.sha256()) rc = -EILSEQ;
          done(rc, std::move(payload));
      }, nullptr);
}

void pg::put(const osd::immutable_replica_request& request, completion done) {
    if (request.data().size() > object_store::blob_size || request.sha256().size() != 32 ||
        digest(request.data()) != request.sha256()) return done(-EINVAL);
    const auto& name = request.object_name();
    osd::immutable_record value;
    const auto rc = record(name, &value);
    if (rc && rc != -ENOENT && rc != -ENODATA) return done(rc);
    if (!rc && value.state() == osd::immutable_record::DELETED) return done(-ESTALE);
    if (!rc && (value.sha256() != request.sha256() || value.size() != request.data().size())) return done(-EEXIST);
    value.set_epoch(_config.epoch());
    value.set_state(osd::immutable_record::LIVE);
    value.set_sha256(request.sha256());
    value.set_size(request.data().size());
    auto write = [self = shared_from_this(), name, data = std::string_view(request.data()), value]
                 (completion complete) {
        self->write_payload(name, data, [self, name, value, complete = std::move(complete)](int rc) mutable {
            if (rc) return complete(rc);
            self->persist(name, value, std::move(complete));
        });
    };
    if (rc) return write(std::move(done));
    verify(name, value, [write = std::move(write), done = std::move(done)](int result, dma_buffer) mutable {
        if (result != -EILSEQ) return done(result);
        write(std::move(done));
    });
}

void pg::reclaim(const std::string& name, completion done) {
    _objects.release_payload(name, [self = shared_from_this(), done = std::move(done)](int rc) mutable {
        if (rc) return done(rc);
        storage_flush(self->_shard, std::move(done));
    });
}

void pg::remove(const std::string& name, completion done) {
    osd::immutable_record value;
    const auto rc = record(name, &value);
    if (rc && rc != -ENOENT && rc != -ENODATA) return done(rc);
    if (!rc && value.state() == osd::immutable_record::DELETED) return reclaim(name, std::move(done));
    value.Clear();
    value.set_epoch(_config.epoch());
    value.set_state(osd::immutable_record::DELETED);
    auto tombstone = [self = shared_from_this(), name, value, done = std::move(done)](int rc) mutable {
        if (rc) return done(rc);
        self->persist(name, value, [self, name, done = std::move(done)](int rc) mutable {
            if (rc) return done(rc);
            self->reclaim(name, std::move(done));
        });
    };
    if (rc == -ENOENT) return write_payload(name, {}, std::move(tombstone));
    tombstone(0);
}

void pg::replica(const osd::immutable_replica_request& request, completion done) {
    using operation = osd::immutable_replica_request;
    if (const auto rc = status(request.epoch())) return done(rc);
    if (request.target_osd() != _node) return done(-EAGAIN);
    const auto& name = request.object_name();
    if (name.empty() || name.size() > 4096 ||
        (request.operation() != operation::PUT && request.operation() != operation::DELETE) ||
        (request.operation() == operation::DELETE && (!request.data().empty() || !request.sha256().empty())))
        return done(-EINVAL);
    if (_readers.contains(name) || !_mutations.insert(name).second) return done(-EBUSY);
    auto finish = [self = shared_from_this(), name, done = std::move(done)](int rc) {
        self->_mutations.erase(name);
        done(rc);
        self->finish_stop();
    };
    if (request.operation() == operation::PUT) return put(request, std::move(finish));
    remove(name, std::move(finish));
}

int pg::stat(const std::string& name, uint64_t epoch, uint32_t* size) const {
    if (const auto rc = status(epoch)) return rc;
    if (_mutations.contains(name)) return -EAGAIN;
    osd::immutable_record value;
    const auto rc = record(name, &value);
    if (rc == -ENODATA || (!rc && value.state() == osd::immutable_record::DELETED)) return -ENOENT;
    if (rc) return rc;
    *size = value.size();
    return 0;
}

void pg::read(const osd::read_request* request, osd::read_reply* response, google::protobuf::Closure* done,
              google::protobuf::RpcController* controller) {
    uint32_t size{};
    auto finish = [response, done](int rc) { response->set_state(rc); done->Run(); };
    if (const auto rc = stat(request->object_name(), request->immutable_epoch(), &size)) return finish(rc);
    osd::immutable_record value;
    if (const auto rc = record(request->object_name(), &value)) return finish(rc);
    ++_readers[request->object_name()];
    verify(request->object_name(), value,
      [self = shared_from_this(), request, response, finish, size, controller](int rc, dma_buffer payload) {
          auto complete = [self, finish](int result) {
              finish(result);
              self->finish_stop();
          };
          auto reader = self->_readers.find(request->object_name());
          if (--reader->second == 0) self->_readers.erase(reader);
          if (!rc && request->offset() < size) {
              const auto length = std::min(request->length(), size - request->offset());
              auto* transport = dynamic_cast<msg::rpc_controller*>(controller);
              if (transport && length >= 1024 * 1024) {
                  auto owner = std::make_shared<dma_buffer>(payload);
                  if (transport->attach_payload(msg::rpc_controller::direction::response, *response,
                        {osd::read_reply::kDataFieldNumber,
                         std::shared_ptr<const char>(owner, owner->data() + request->offset()), length}))
                      return complete(0);
              }
              response->set_data(payload.data() + request->offset(), length);
          }
          complete(rc);
      });
}

int pg::list(const std::string& prefix, const std::string& marker, uint32_t limit, uint64_t epoch,
             std::vector<object_store::object_info>* entries, bool* more) const {
    if (const auto rc = status(epoch)) return rc;
    if (!limit) return -EINVAL;
    const auto rc = _objects.visit_names([&](const std::string& name) {
        if (!name.starts_with(prefix) || name <= marker) return 0;
        uint32_t size{};
        const auto result = stat(name, epoch, &size);
        if (result == -ENOENT) return 0;
        if (result) return result;
        entries->push_back({name, size});
        return 0;
    });
    if (rc) return rc;
    std::sort(entries->begin(), entries->end(), [](const auto& first, const auto& second) {
        return first.object_name < second.object_name;
    });
    *more = entries->size() > limit;
    if (*more) entries->resize(limit);
    return 0;
}

void pg::stop(completion done) {
    freeze();
    _stop = std::move(done);
    finish_stop();
}

void pg::finish_stop() {
    if (!_stop || !_mutations.empty() || !_readers.empty()) return;
    _objects.stop([self = shared_from_this(), done = std::exchange(_stop, {})](void*, int rc) mutable {
        if (rc) return done(rc);
        spdk_blob_close(self->_config_blob, [](void* arg, int result) {
            std::unique_ptr<completion> callback(static_cast<completion*>(arg));
            (*callback)(result);
        }, new completion(std::move(done)));
    }, nullptr);
}
}
