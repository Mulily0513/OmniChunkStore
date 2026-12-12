#pragma once

#include "decision_apply.h"
#include "localstore/kvstore/kv_store.h"

#include <charconv>
#include <openssl/evp.h>

namespace immutable {

class decision_store final : public std::enable_shared_from_this<decision_store> {
public:
    static std::shared_ptr<decision_store> create(kvstore& kv, uint64_t pool, uint64_t pg, uint64_t epoch,
                                                  std::span<const int32_t> members, size_t minimum) {
        return std::shared_ptr<decision_store>(new decision_store(kv, pool, pg, epoch, members, minimum));
    }

private:
    decision_store(kvstore& kv, uint64_t pool, uint64_t pg, uint64_t epoch,
                   std::span<const int32_t> members, size_t minimum)
      : _kv(kv), _prefix("immutable-decision/" + std::to_string(pool) + "/" + std::to_string(pg) + "/" +
                         std::to_string(epoch) + "/"), _pool(pool), _pg(pg), _epoch(epoch), _members(members.begin(), members.end()),
        _minimum(minimum), _table(epoch, members, minimum) {}

public:
    int recover() {
        if (_ready || !_epoch) return -EINVAL;
        raft_index_t recovered_through = 0;
        const auto watermark = _kv.get(_prefix + "applied");
        if (watermark) {
            const auto end = watermark->data() + watermark->size();
            const auto result = std::from_chars(watermark->data(), end, recovered_through);
            if (result.ec != std::errc{} || result.ptr != end || recovered_through <= 0) return -EIO;
        }
        decision_table recovered(_epoch, _members, _minimum);
        const auto generation = _kv.get(_prefix + "generation");
        if (generation) {
            const auto split = generation->find('/');
            if (split == std::string::npos) return -EIO;
            const auto index = parse_positive(std::string_view(*generation).substr(0, split));
            const auto term = parse_positive(std::string_view(*generation).substr(split + 1));
            if (!index || !term || index > recovered_through) return -EIO;
            _active_generation = *generation;
        }
        if (!_kv.visit_prefix(object_prefix(_active_generation), [&](std::string_view object, std::string_view value) {
            return recovered_through > 0 && recovered.restore_record(object, value);
        })) return -EIO;
        _table = std::move(recovered);
        _durable_index = recovered_through;
        _ready = true;
        return 0;
    }

    void stage_snapshot_record(raft_index_t index, raft_term_t term, std::string_view object,
                               std::string_view bytes, std::function<void(int)> done) {
        if (!_ready || _pending || index <= 0 || term <= 0 || index < _durable_index) return done(-EINVAL);
        const auto generation = snapshot_generation(index, term);
        if (_active_generation == generation) {
            const auto previous = _kv.get(object_prefix(generation) + std::string(object));
            return done(previous && *previous == bytes ? 0 : -EIO);
        }
        if (object.empty() || object.size() > 4096 || !decision::decode_record(_epoch, _members, bytes))
            return done(-EINVAL);
        const auto key = object_prefix(generation) + std::string(object);
        if (const auto previous = _kv.get(key); previous && *previous != bytes) return done(-EIO);
        _kv.put(key, std::string(bytes));
        _kv.on_pending_commit(std::move(done));
    }

    void publish_snapshot(raft_index_t index, raft_term_t term, size_t expected_records,
                          std::function<void(int)> done, std::optional<std::string> seal = std::nullopt) {
        if (!_ready || _pending || index <= 0 || term <= 0 || index < _durable_index) return done(-EINVAL);
        if (seal && (seal->size() != 41 || seal->front() != '\x03' ||
                     seal->find_first_not_of('\0', 1) >= 9)) return done(-EINVAL);
        auto generation = snapshot_generation(index, term);
        decision_table next(_epoch, _members, _minimum);
        size_t count = 0;
        if (!_kv.visit_prefix(object_prefix(generation), [&](std::string_view object, std::string_view bytes) {
            return count++ < expected_records && next.restore_record(object, bytes);
        }) || count != expected_records) return done(-EINVAL);
        _pending = true;
        _kv.put(_prefix + "generation", generation);
        if (seal) _kv.put(_prefix + "migration_seal", std::move(*seal));
        else if (_kv.get(_prefix + "migration_seal")) _kv.remove(_prefix + "migration_seal");
        _kv.put(_prefix + "applied", std::to_string(index));
        _kv.on_pending_commit([this, keep_alive = shared_from_this(), index, generation = std::move(generation),
                               next = std::move(next), done = std::move(done)](int rc) mutable {
            if (!rc) {
                _table = std::move(next);
                _active_generation = std::move(generation);
                _durable_index = index;
            }
            _pending = false;
            done(rc);
        });
    }

    auto snapshot_records() const { return _table.snapshot_records(); }

    std::optional<std::string> snapshot_migration_seal() const {
        if (!_ready || _pending) return std::nullopt;
        return _kv.get(_prefix + "migration_seal");
    }

    using migration_records = std::vector<std::pair<std::string, std::string>>;
    using migration_digest = std::array<unsigned char, 32>;

    bool matches_placement(uint64_t pool, uint64_t pg, uint64_t epoch, std::span<const int32_t> members,
                           size_t minimum) const {
        return pool == _pool && pg == _pg && epoch == _epoch && minimum == _minimum &&
               std::ranges::equal(_members, members);
    }

    int check_migration_records(uint64_t epoch, const migration_records& records) const {
        if (!_ready || _pending) return -EAGAIN;
        if (epoch != _epoch) return -ESTALE;
        std::string_view previous;
        for (const auto& [object, value] : records) {
            if (object <= previous) return -EINVAL;
            previous = object;
            if (const auto rc = _table.stage_import(epoch, object, value, [](auto&&, auto&&) {})) return rc;
        }
        for (const auto& existing : snapshot_records()) {
            if (!std::binary_search(records.begin(), records.end(), existing)) return -EEXIST;
        }
        return 0;
    }

    std::optional<migration_digest> migration_content_digest(uint64_t fence_revision,
                                                               const migration_records& records) const {
        if (!fence_revision) return std::nullopt;
        std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context(EVP_MD_CTX_new(), EVP_MD_CTX_free);
        if (!context || EVP_DigestInit_ex(context.get(), EVP_sha256(), nullptr) != 1) return std::nullopt;
        auto write = [&context](const void* data, size_t size) {
            return EVP_DigestUpdate(context.get(), data, size) == 1;
        };
        auto write_uint64 = [&write](uint64_t value) {
            std::array<unsigned char, 8> bytes{};
            for (size_t offset = 0; offset < bytes.size(); ++offset)
                bytes[offset] = static_cast<unsigned char>(value >> (offset * 8));
            return write(bytes.data(), bytes.size());
        };
        constexpr char domain[] = "omnistore/immutable-migration/v1";
        if (!write(domain, sizeof(domain))) return std::nullopt;
        for (auto value : {_pool, _pg, _epoch, fence_revision, static_cast<uint64_t>(_members.size())})
            if (!write_uint64(value)) return std::nullopt;
        for (auto member : _members) {
            if (!write_uint64(member)) return std::nullopt;
        }
        if (!write_uint64(records.size())) return std::nullopt;
        for (const auto& [object, value] : records) {
            if (!write_uint64(object.size()) || !write(object.data(), object.size()) ||
                !write_uint64(value.size()) || !write(value.data(), value.size())) return std::nullopt;
        }
        std::array<unsigned char, 32> result{};
        unsigned int size{};
        if (EVP_DigestFinal_ex(context.get(), result.data(), &size) != 1 || size != result.size())
            return std::nullopt;
        return result;
    }

    static std::string migration_seal(uint64_t fence_revision, const migration_digest& digest) {
        std::string bytes(1, '\x03');
        for (size_t offset = 0; offset < 8; ++offset)
            bytes.push_back(static_cast<char>(fence_revision >> (offset * 8)));
        bytes.append(reinterpret_cast<const char*>(digest.data()), digest.size());
        return bytes;
    }

    bool has_durable_migration_seal(uint64_t fence_revision, const migration_digest& digest) const {
        return durable_migration_digest(fence_revision) == digest &&
               _kv.get(_prefix + "migration_seal") == migration_seal(fence_revision, digest);
    }

    std::optional<migration_digest> durable_migration_digest(uint64_t fence_revision) const {
        if (!_ready || _pending || !_durable_index) return std::nullopt;
        return migration_content_digest(fence_revision, snapshot_records());
    }

    std::optional<decision_duty> next_duty(const std::pair<std::string, int32_t>& cursor,
                                           bool audit = false) const {
        return _ready && !_pending ? _table.next_duty(cursor, audit) : std::nullopt;
    }

    int check_reservation(uint64_t epoch, std::string_view object, decision_identity identity) const {
        if (!_ready || _pending || _table.status(object) == decision::state::absent) return -EAGAIN;
        return _table.stage({decision_operation::reserve, epoch, object, identity},
                            [](auto&&, auto&&) {});
    }

    int check_committed(uint64_t epoch, std::string_view object, decision_identity identity) const {
        if (const auto rc = check_reservation(epoch, object, identity)) return rc;
        return _table.status(object) == decision::state::committed ? 0 : -EAGAIN;
    }

    bool has_delete_intent(std::string_view object) const {
        if (!_ready || _pending) return false;
        const auto state = _table.status(object);
        return state == decision::state::deleting || state == decision::state::deleted;
    }

    int read_status(std::string_view object) const {
        if (!_ready || _pending) return -EAGAIN;
        switch (_table.status(object)) {
        case decision::state::absent:
        case decision::state::deleting:
        case decision::state::deleted: return -ENOENT;
        case decision::state::reserved: return -EAGAIN;
        case decision::state::committed: return 0;
        }
        return -EIO;
    }
    void apply(const raft::entry& entry, state_machine_apply* complete) {
        if (!_ready || _pending) {
            complete->complete(-EBUSY);
            return;
        }
        if (!entry.metadata.empty() && entry.metadata.front() == '\x03') {
            if (entry.index <= 0 || entry.type != RAFT_LOGTYPE_WRITE || !entry.payload.empty() ||
                entry.metadata.size() != 41) return complete->complete(-EINVAL);
            if (entry.index <= _durable_index) return complete->complete(0);
            uint64_t fence_revision{};
            for (size_t offset = 0; offset < 8; ++offset)
                fence_revision |= uint64_t(static_cast<unsigned char>(entry.metadata[1 + offset])) << (offset * 8);
            migration_digest digest{};
            std::memcpy(digest.data(), entry.metadata.data() + 9, digest.size());
            if (migration_content_digest(fence_revision, snapshot_records()) != digest)
                return complete->complete_applied(-EINVAL);
            const auto key = _prefix + "migration_seal";
            const auto existing = _kv.get(key);
            if (existing && *existing != entry.metadata) return complete->complete_applied(-EEXIST);
            _pending = true;
            _kv.put(key, entry.metadata);
            _kv.put(_prefix + "applied", std::to_string(entry.index));
            _kv.on_pending_commit([self = shared_from_this(), index = entry.index, complete](int rc) {
                if (!rc) self->_durable_index = index;
                self->_pending = false;
                complete->complete(rc);
            });
            return;
        }
        apply_decision(_table, entry, _durable_index, complete,
          [this](raft_index_t index, std::string object, decision record, state_machine_apply* done) {
              _pending = true;
              _kv.put(object_prefix(_active_generation) + object, record.encode_record());
              _kv.put(_prefix + "applied", std::to_string(index));
              _kv.on_pending_commit([this, keep_alive = shared_from_this(), index, object = std::move(object),
                                     record = std::move(record), done](int rc) mutable {
                  if (!rc) {
                      _table.install(std::move(object), std::move(record));
                      _durable_index = index;
                  }
                  _pending = false;
                  done->complete(rc);
              });
          });
    }

private:
    kvstore& _kv;
    std::string _prefix;
    uint64_t _pool, _pg, _epoch;
    std::vector<int32_t> _members;
    size_t _minimum;
    decision_table _table;
    raft_index_t _durable_index{};
    bool _ready{};
    static raft_index_t parse_positive(std::string_view value) {
        raft_index_t number{};
        const auto end = value.data() + value.size();
        const auto result = std::from_chars(value.data(), end, number);
        return result.ec == std::errc{} && result.ptr == end && number > 0 ? number : 0;
    }

    static std::string snapshot_generation(raft_index_t index, raft_term_t term) {
        return std::to_string(index) + "/" + std::to_string(term);
    }

    std::string object_prefix(std::string_view generation) const {
        if (generation.empty()) return _prefix + "object/";
        return _prefix + "snapshot/" + std::string(generation) + "/object/";
    }

    bool _pending{};
    std::string _active_generation;
};

}
