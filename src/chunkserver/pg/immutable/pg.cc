#include "pg.h"
#include "localstore/storage_manager.h"
#include "pg/blob_types.h"
#include "runtime/utils.h"
#include "transport/rpc/rpc_controller.h"

#include <openssl/evp.h>
#include <algorithm>
#include <cstring>
#include <endian.h>

namespace immutable {
static_assert(object_store::blob_size == checksum::max_size);
static_assert(checksum::block_size % object_store::unit_size == 0);

namespace {
std::string_view content_identity(const osd::immutable_record& record) {
    return record.format() == checksum::format ? record.content_sha256() : record.sha256();
}

std::string native_key(ChunkID id) {
    id = htobe64(id);
    return std::string(reinterpret_cast<const char*>(&id), sizeof(id));
}
}

pg::pg(int node, uint32_t shard, uint64_t pool, uint64_t id, spdk_blob* config_blob,
       osd::immutable_config config, object_store::container objects,
       std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool, object_store::container native_objects)
  : _node(node), _shard(shard), _config_blob(config_blob), _config(std::move(config)),
    _objects(storage_manager::open_object_store(shard)), _native_objects(storage_manager::open_object_store(shard)),
    _payload_pool(std::move(payload_pool)) {
    const auto name = std::to_string(pool) + "." + std::to_string(id);
    _objects.set_pg(name);
    _objects.load(std::move(objects));
    _native_objects.set_pg(name + ::pg::native_object_namespace_suffix);
    _native_objects.load(std::move(native_objects));
}

void pg::freeze() {
    if (std::exchange(_frozen, true)) return;
    if (_on_freeze) std::exchange(_on_freeze, {})();
}

void pg::on_freeze(std::function<void()> handler) {
    if (_frozen) handler();
    else _on_freeze = std::move(handler);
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

int decode_record(std::string_view value, uint64_t epoch, osd::immutable_record* out) {
    if (value.size() > 4096 || !out->ParseFromArray(value.data(), value.size()) ||
        out->epoch() != epoch || out->chunk_id()) return -EILSEQ;
    if (out->format() == checksum::format) {
        if (!out->sha256().empty()) return -EILSEQ;
    } else if (out->format() != 0 || !out->content_sha256().empty() || !out->crc32c_le().empty()) {
        return -EILSEQ;
    }
    if (out->state() == osd::immutable_record::DELETED)
        return out->size() == 0 && content_identity(*out).empty() && out->crc32c_le().empty() ? 0 : -EILSEQ;
    if (out->state() != osd::immutable_record::LIVE || content_identity(*out).size() != 32 ||
        out->size() > checksum::max_size) return -EILSEQ;
    return out->format() == checksum::format && out->crc32c_le().size() != checksum::encoded_size(out->size())
        ? -EILSEQ : 0;
}

int decode_native_record(std::string_view value, uint64_t epoch, ChunkID id, osd::immutable_record* out) {
    if (!id || value.size() <= sizeof(uint32_t) || value.size() > 4096) return -EILSEQ;
    uint32_t expected;
    std::memcpy(&expected, value.data() + value.size() - sizeof(expected), sizeof(expected));
    value.remove_suffix(sizeof(expected));
    if (checksum::crc32c(value) != le32toh(expected) || !out->ParseFromArray(value.data(), value.size()) ||
        out->format() != native_record_format || out->epoch() != epoch || out->chunk_id() != id ||
        !out->sha256().empty() || !out->content_sha256().empty()) return -EILSEQ;
    if (out->state() == osd::immutable_record::DELETED)
        return !out->size() && out->crc32c_le().empty() ? 0 : -EILSEQ;
    return out->state() == osd::immutable_record::LIVE && out->size() <= checksum::max_size &&
        out->crc32c_le().size() == checksum::encoded_size(out->size()) ? 0 : -EILSEQ;
}

int pg::record(const std::string& name, osd::immutable_record* out, ChunkID id) const {
    std::string_view value;
    const auto& store = objects(id);
    const auto rc = store.get_xattr(name, "immutable_record", value);
    if (rc) return rc;
    const auto result = id ? decode_native_record(value, _config.epoch(), id, out)
                           : decode_record(value, _config.epoch(), out);
    if (result) return result;
    if (out->state() == osd::immutable_record::LIVE && out->format() != 0) {
        uint32_t stored_size{};
        if (!store.stat_size(name, &stored_size) || stored_size != std::max<uint32_t>(out->size(), 1))
            return -EILSEQ;
    }
    return 0;
}

void pg::persist(const std::string& name, const osd::immutable_record& record, completion done) {
    auto encoded = record.SerializeAsString();
    if (record.chunk_id()) {
        const auto crc = htole32(checksum::crc32c(encoded));
        encoded.append(reinterpret_cast<const char*>(&crc), sizeof(crc));
    }
    objects(record.chunk_id()).persist_xattr(name, "immutable_record", encoded,
      [self = shared_from_this(), done = std::move(done)](int rc) {
          if (rc) self->freeze();
          done(rc);
      });
}

void pg::write_payload(const std::string& name, std::string_view data, completion done, ChunkID id) {
    const auto logical_size = std::max<size_t>(1, data.size());
    auto payload = _payload_pool->allocate(logical_size);
    if (!payload) return done(-EBUSY);
    if (!data.empty()) std::memcpy(payload.data(), data.data(), data.size());
    const auto io_size = utils::align_up<size_t>(logical_size, object_store::unit_size);
    if (io_size > data.size()) std::memset(payload.data() + data.size(), 0, io_size - data.size());
    auto* bytes = payload.data();
    objects(id).write_staged(name, bytes, logical_size,
      [self = shared_from_this(), payload = std::move(payload), done = std::move(done)](void*, int rc) mutable {
          payload = {};
          if (rc) return done(rc);
          storage_flush(self->_shard, std::move(done));
      }, nullptr);
}

void pg::read_verified(const std::string& name, osd::immutable_record value, checksum::range range,
                       std::function<void(int, dma_buffer)> done) {
    if (!range.bytes) return done(0, {});
    const auto io_size = utils::align_up<size_t>(range.bytes, object_store::unit_size);
    auto payload = _payload_pool->allocate_range(io_size);
    if (!payload) return done(-EBUSY, {});
    auto* bytes = payload.data();
    objects(value.chunk_id()).read(name, range.start, bytes, io_size,
      [value = std::move(value), range, payload = std::move(payload), done = std::move(done)](void*, int rc) mutable {
          if (rc) { payload = {}; return done(rc, {}); }
          const std::string_view data(payload.data(), range.bytes);
          const bool valid = value.format() != 0
              ? checksum::verify(data, std::string_view(value.crc32c_le()).substr(
                  range.start / checksum::block_size * checksum::entry_size, checksum::encoded_size(range.bytes)))
              : digest(data) == value.sha256();
          if (!valid) { payload = {}; return done(-EILSEQ, {}); }
          done(0, std::move(payload));
      }, nullptr);
}

void pg::put(const osd::immutable_replica_request& request, completion done) {
    if (request.data().size() > checksum::max_size || request.sha256().size() != 32) return done(-EINVAL);
    const bool has_crc = request.checksum_format() == checksum::format;
    if (has_crc ? !checksum::verify(request.data(), request.crc32c_le())
                : request.checksum_format() != 0 || !request.crc32c_le().empty()) return done(-EINVAL);
    const auto& name = request.object_name();
    osd::immutable_record value;
    const auto rc = record(name, &value);
    if (rc && rc != -ENOENT && rc != -ENODATA) return done(rc);
    if (!rc && value.state() == osd::immutable_record::DELETED) return done(-ESTALE);
    if (!rc && (content_identity(value) != request.sha256() || value.size() != request.data().size()))
        return done(-EEXIST);
    if (digest(request.data()) != request.sha256()) return done(-EINVAL);
    auto next = value;
    next.set_epoch(_config.epoch());
    next.set_state(osd::immutable_record::LIVE);
    next.set_size(request.data().size());
    if (has_crc) {
        next.set_format(checksum::format);
        next.clear_sha256();
        next.set_content_sha256(request.sha256());
        next.set_crc32c_le(request.crc32c_le());
    } else if (next.format() == 0) {
        next.set_sha256(request.sha256());
    }
    auto write = [self = shared_from_this(), name, data = std::string_view(request.data()), next = std::move(next)]
                 (completion complete) {
        self->write_payload(name, data, [self, name, next, complete = std::move(complete)](int rc) mutable {
            if (rc) return complete(rc);
            self->persist(name, next, std::move(complete));
        });
    };
    if (rc) return write(std::move(done));
    const auto full = checksum::cover(value.size(), 0, value.size());
    read_verified(name, std::move(value), full,
      [shard = _shard, write = std::move(write), done = std::move(done)](int result, dma_buffer) mutable {
        if (result == -EILSEQ) return write(std::move(done));
        if (result) return done(result);
        storage_flush(shard, std::move(done));
    });
}

void pg::put_native(const std::string& name, const osd::native_chunk_request& request, completion done) {
    const auto id = request.chunk_id();
    osd::immutable_record value;
    const auto rc = record(name, &value, id);
    if (!rc) return done(value.state() == osd::immutable_record::LIVE ? -EEXIST : -ESTALE);
    if (rc != -ENOENT) return done(rc == -ENODATA ? -EILSEQ : rc);
    if (!checksum::verify(request.data(), request.crc32c_le())) return done(-EINVAL);
    value.Clear();
    value.set_epoch(_config.epoch());
    value.set_chunk_id(id);
    value.set_format(native_record_format);
    value.set_state(osd::immutable_record::LIVE);
    value.set_size(request.data().size());
    value.set_crc32c_le(request.crc32c_le());
    write_payload(name, request.data(),
      [self = shared_from_this(), name, value = std::move(value), done = std::move(done)](int result) mutable {
        if (result) return done(result);
        self->persist(name, value, std::move(done));
      }, id);
}

void pg::remove(const std::string& name, completion done, ChunkID id) {
    osd::immutable_record value;
    const auto rc = record(name, &value, id);
    if (rc && rc != -ENOENT && rc != -ENODATA) return done(rc);
    if (!rc && value.state() == osd::immutable_record::DELETED) return objects(id).release_payload(name, std::move(done));
    value.Clear();
    value.set_epoch(_config.epoch());
    value.set_chunk_id(id);
    value.set_format(id ? native_record_format : checksum::format);
    value.set_state(osd::immutable_record::DELETED);
    auto tombstone = [self = shared_from_this(), id, name, value, done = std::move(done)](int rc) mutable {
        if (rc) return done(rc);
        self->persist(name, value, [self, id, name, done = std::move(done)](int rc) mutable {
            if (rc) return done(rc);
            self->objects(id).release_payload(name, std::move(done));
        });
    };
    if (rc == -ENOENT) return write_payload(name, {}, std::move(tombstone), id);
    tombstone(0);
}

void pg::replica(const osd::immutable_replica_request& request, completion done) {
    using operation = osd::immutable_replica_request;
    if (const auto rc = status(request.epoch())) return done(rc);
    if (request.target_osd() != _node) return done(-EAGAIN);
    const auto& name = request.object_name();
    if (name.empty() || name.size() > max_object_name_size ||
        (request.operation() != operation::PUT && request.operation() != operation::DELETE) ||
        (request.operation() == operation::DELETE && (!request.data().empty() || !request.sha256().empty() ||
            request.checksum_format() != 0 || !request.crc32c_le().empty())))
        return done(-EINVAL);
    mutate(name, 0, std::move(done), [this, &request](const auto& key, completion finish) {
        if (request.operation() == operation::PUT) return put(request, std::move(finish));
        remove(key, std::move(finish));
    });
}

template<class Mutation>
void pg::mutate(const std::string& name, ChunkID id, completion done, Mutation&& run) {
    auto& mutations = id ? _native_mutations : _mutations;
    const auto& readers = id ? _native_readers : _readers;
    if (readers.contains(name) || !mutations.insert(name).second) return done(-EBUSY);
    auto finish = [self = shared_from_this(), name, id, done = std::move(done)](int rc) {
        (id ? self->_native_mutations : self->_mutations).erase(name);
        done(rc);
        self->finish_stop();
    };
    run(name, std::move(finish));
}

int pg::live_record(const std::string& name, uint64_t epoch, osd::immutable_record* value, ChunkID id) const {
    if (const auto rc = status(epoch)) return rc;
    if ((id ? _native_mutations : _mutations).contains(name)) return -EAGAIN;
    const auto rc = record(name, value, id);
    if (rc == -ENODATA || (!rc && value->state() == osd::immutable_record::DELETED)) return -ENOENT;
    return rc;
}

int pg::stat(const std::string& name, uint64_t epoch, uint32_t* size) const {
    osd::immutable_record value;
    const auto rc = live_record(name, epoch, &value);
    if (rc) return rc;
    *size = value.size();
    return 0;
}

void pg::read(const osd::read_request* request, osd::read_reply* response, google::protobuf::Closure* done,
              google::protobuf::RpcController* controller) {
    read_object(std::cref(request->object_name()), 0, request->immutable_epoch(), request->offset(), request->length(),
                response, done, controller);
}

template<class Key, class Reply>
void pg::read_object(Key key, ChunkID id, uint64_t epoch, uint64_t offset, uint64_t length,
                     Reply* response, google::protobuf::Closure* done, google::protobuf::RpcController* controller) {
    const std::string& name = key;
    auto finish = [response, done](int rc) { response->set_state(rc); done->Run(); };
    osd::immutable_record value;
    if (const auto rc = live_record(name, epoch, &value, id)) return finish(rc);
    auto range = checksum::cover(value.size(), offset, length);
    if (!range.length) return finish(0);
    if (value.format() == 0) {
        range.start = 0;
        range.bytes = value.size();
        range.skip = static_cast<uint32_t>(offset);
    }
    ++(id ? _native_readers : _readers)[name];
    read_verified(name, std::move(value), range,
      [self = shared_from_this(), key, id, response, finish, range, controller](int rc, dma_buffer payload) {
          auto complete = [self, finish](int result) {
              finish(result);
              self->finish_stop();
          };
          auto& readers = id ? self->_native_readers : self->_readers;
          auto reader = readers.find(static_cast<const std::string&>(key));
          if (--reader->second == 0) readers.erase(reader);
          if (!rc) {
              auto* transport = dynamic_cast<msg::rpc_controller*>(controller);
              if (transport && range.length >= 1024 * 1024) {
                  auto owner = std::make_shared<dma_buffer>(std::move(payload));
                  if (transport->attach_payload(msg::rpc_controller::direction::response, *response,
                        {Reply::kDataFieldNumber,
                         std::shared_ptr<const char>(owner, owner->data() + range.skip), range.length}))
                      return complete(0);
                  payload = std::move(*owner);
              }
              response->set_data(payload.data() + range.skip, range.length);
          }
          complete(rc);
      });
}

void pg::native(const osd::native_chunk_request* request, osd::native_chunk_reply* response,
                google::protobuf::Closure* done, google::protobuf::RpcController* controller) {
    using operation = osd::native_chunk_request;
    auto finish = [response, done](int rc) { response->set_state(rc); done->Run(); };
    const auto id = request->chunk_id();
    const auto op = request->operation();
    if (!id || (op != operation::PUT && (!request->data().empty() || !request->crc32c_le().empty())) ||
        (op != operation::READ && (request->offset() || request->length()))) return finish(-EINVAL);
    if (const auto rc = status(request->epoch())) return finish(rc);
    if (request->target_osd() != _node) return finish(-EAGAIN);
    auto name = native_key(id);
    if (op == operation::READ)
        return read_object(std::move(name), id, request->epoch(), request->offset(), request->length(),
                           response, done, controller);
    if (op == operation::STAT) {
        osd::immutable_record value;
        const auto rc = live_record(name, request->epoch(), &value, id);
        if (!rc) response->set_size(value.size());
        return finish(rc);
    }
    if (op != operation::PUT && op != operation::DELETE) return finish(-EINVAL);
    mutate(name, id, std::move(finish), [this, request, id, op](const auto& key, completion complete) {
        if (op == operation::PUT) return put_native(key, *request, std::move(complete));
        remove(key, std::move(complete), id);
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
    if (!_stop || !_mutations.empty() || !_readers.empty() || !_native_mutations.empty() || !_native_readers.empty()) return;
    _objects.stop([self = shared_from_this(), done = std::exchange(_stop, {})](void*, int rc) mutable {
        if (rc) return done(rc);
        self->_native_objects.stop([self, done = std::move(done)](void*, int rc) mutable {
            if (rc) return done(rc);
            spdk_blob_close(self->_config_blob, [](void* arg, int result) {
                std::unique_ptr<completion> callback(static_cast<completion*>(arg));
                (*callback)(result);
            }, new completion(std::move(done)));
        }, nullptr);
    }, nullptr);
}
}
