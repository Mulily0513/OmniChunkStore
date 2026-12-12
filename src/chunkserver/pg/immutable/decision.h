#pragma once

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdint>
#include <span>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>
#include <utility>

namespace immutable {

struct decision_identity {
    std::array<uint8_t, 32> digest{};
    uint32_t size{};
    bool operator==(const decision_identity&) const = default;
};

class decision {
public:
    enum class state { absent, reserved, committed, deleting, deleted };

    explicit decision(uint64_t epoch) : _epoch(epoch) {}
    state status() const { return _state; }

    int reserve(uint64_t epoch, const decision_identity& identity) {
        if (!epoch || epoch != _epoch || _state == state::deleting || _state == state::deleted) return -ESTALE;
        if (identity.size > (4u << 20)) return -EINVAL;
        if (_state != state::absent) return _identity == identity ? 0 : -EEXIST;
        _identity = identity;
        _state = state::reserved;
        return 0;
    }

    std::string encode_record() const {
        std::string bytes{2, static_cast<char>(_state)};
        auto append = [&](uint32_t value) {
            for (unsigned offset = 0; offset < 32; offset += 8)
                bytes.push_back(static_cast<char>((value >> offset) & 0xff));
        };
        append(_identity.size);
        bytes.append(reinterpret_cast<const char*>(_identity.digest.data()), _identity.digest.size());
        const auto& pending = _state == state::committed ? _pending_publish : _pending_delete;
        for (auto member : pending) append(static_cast<uint32_t>(member));
        return bytes;
    }

    static std::optional<decision> decode_record(uint64_t epoch, std::span<const int32_t> members,
                                                  std::string_view bytes) {
        constexpr size_t header_size = 38;
        if (!epoch || bytes.size() < header_size || (bytes[0] != 1 && bytes[0] != 2) ||
            (bytes.size() - header_size) % 4 != 0 || (bytes.size() - header_size) / 4 > members.size())
            return std::nullopt;
        auto status = static_cast<unsigned char>(bytes[1]);
        if (status < static_cast<unsigned>(state::reserved) || status > static_cast<unsigned>(state::deleted))
            return std::nullopt;
        decision record(epoch);
        record._state = static_cast<state>(status);
        const bool legacy = bytes[0] == 1;
        const bool has_members = bytes.size() > header_size;
        if ((!has_members && record._state == state::deleting) ||
            (has_members && record._state != state::deleting && (legacy || record._state != state::committed)))
            return std::nullopt;
        bytes.remove_prefix(2);
        auto read = [&]() {
            uint32_t value = 0;
            for (unsigned offset = 0; offset < 32; offset += 8) {
                value |= static_cast<uint32_t>(static_cast<unsigned char>(bytes.front())) << offset;
                bytes.remove_prefix(1);
            }
            return value;
        };
        record._identity.size = read();
        if (record._identity.size > (4u << 20)) return std::nullopt;
        for (auto& byte : record._identity.digest) {
            byte = static_cast<uint8_t>(bytes.front());
            bytes.remove_prefix(1);
        }
        auto& pending = record._state == state::committed ? record._pending_publish : record._pending_delete;
        while (!bytes.empty()) {
            const auto member = read();
            if (!member || member > INT32_MAX || std::find(members.begin(), members.end(), member) == members.end() ||
                std::find(pending.begin(), pending.end(), member) != pending.end())
                return std::nullopt;
            pending.push_back(static_cast<int32_t>(member));
        }
        if (legacy && record._state == state::committed)
            pending.assign(members.begin(), members.end());
        return record;
    }

    int commit(uint64_t epoch, const decision_identity& identity, std::span<const int32_t> members,
               std::span<const int32_t> verified, size_t minimum) {
        if (!epoch || epoch != _epoch || _state == state::deleting || _state == state::deleted) return -ESTALE;
        if (_state == state::absent) return -ENOENT;
        if (_identity != identity) return -EEXIST;
        if (_state == state::committed) return 0;
        if (!minimum || minimum > members.size()) return -EINVAL;
        for (auto member = members.begin(); member != members.end(); ++member) {
            if (*member <= 0 || std::find(members.begin(), member, *member) != member) return -EINVAL;
        }
        for (auto receipt = verified.begin(); receipt != verified.end(); ++receipt) {
            if (std::find(members.begin(), members.end(), *receipt) == members.end() ||
                std::find(verified.begin(), receipt, *receipt) != receipt) return -EINVAL;
        }
        if (verified.size() < minimum) return -EAGAIN;
        _pending_publish.assign(members.begin(), members.end());
        _state = state::committed;
        return 0;
    }

    std::span<const int32_t> pending_publish() const { return _pending_publish; }
    std::span<const int32_t> pending_delete() const { return _pending_delete; }
    const decision_identity& identity() const { return _identity; }

    int acknowledge_publish(uint64_t epoch, const decision_identity& identity, int32_t member,
                            std::span<const int32_t> members) {
        if (!epoch || epoch != _epoch || _state == state::deleting || _state == state::deleted) return -ESTALE;
        if (_state != state::committed) return -EINVAL;
        if (_identity != identity) return -EEXIST;
        if (std::find(members.begin(), members.end(), member) == members.end()) return -EINVAL;
        std::erase(_pending_publish, member);
        return 0;
    }

    int begin_delete(uint64_t epoch, std::span<const int32_t> members) {
        if (!epoch || epoch != _epoch) return -ESTALE;
        if (_state == state::deleting || _state == state::deleted) return 0;
        if (members.empty()) return -EINVAL;
        for (auto member = members.begin(); member != members.end(); ++member) {
            if (*member <= 0 || std::find(members.begin(), member, *member) != member) return -EINVAL;
        }
        _pending_delete.assign(members.begin(), members.end());
        _state = state::deleting;
        _pending_publish.clear();
        return 0;
    }

    int acknowledge_delete(uint64_t epoch, int32_t member) {
        if (!epoch || epoch != _epoch) return -ESTALE;
        if (_state == state::deleted) return 0;
        if (_state != state::deleting) return -EINVAL;
        auto pending = std::find(_pending_delete.begin(), _pending_delete.end(), member);
        if (pending == _pending_delete.end()) return 0;
        _pending_delete.erase(pending);
        if (_pending_delete.empty()) _state = state::deleted;
        return 0;
    }

private:
    uint64_t _epoch;
    decision_identity _identity;
    state _state{state::absent};
    std::vector<int32_t> _pending_delete;
    std::vector<int32_t> _pending_publish;
};

enum class decision_operation { reserve, commit, begin_delete, acknowledge_delete, acknowledge_publish, import_record };

struct decision_command {
    decision_operation operation;
    uint64_t epoch;
    std::string_view object;
    decision_identity identity{};
    std::span<const int32_t> verified{};
    int32_t member{};
    std::string_view imported_record{};
};

struct decision_duty {
    std::pair<std::string, int32_t> key;
    decision_identity identity;
    bool remove;
};

class decision_table {
public:
    decision_table(uint64_t epoch, std::span<const int32_t> members, size_t minimum)
      : _epoch(epoch), _members(members.begin(), members.end()), _minimum(minimum) {}

    decision::state status(std::string_view object) const {
        const auto record = _objects.find(std::string(object));
        return record == _objects.end() ? decision::state::absent : record->second.status();
    }

    std::optional<decision_duty> next_duty(const std::pair<std::string, int32_t>& cursor,
                                           bool audit = false) const {
        using key_ref = std::pair<std::string_view, int32_t>;
        std::optional<key_ref> first, next;
        const key_ref after{cursor.first, cursor.second};
        for (const auto& [object, record] : _objects) {
            if (audit && record.status() != decision::state::committed) continue;
            const auto pending = record.pending_publish();
            const auto members = audit ? std::span<const int32_t>(_members)
              : record.status() == decision::state::deleting ? record.pending_delete() : pending;
            for (const auto member : members) {
                if (audit && std::find(pending.begin(), pending.end(), member) != pending.end()) continue;
                const key_ref key{object, member};
                if (!first || key < *first) first = key;
                if (key > after && (!next || key < *next)) next = key;
            }
        }
        if (!next) next = first;
        if (!next) return std::nullopt;
        std::string object(next->first);
        const auto& record = _objects.at(object);
        return decision_duty{{std::move(object), next->second}, record.identity(),
                             record.status() == decision::state::deleting};
    }

    template <typename Accept>
    int stage(const decision_command& command, Accept&& accept) const {
        if (!command.epoch || command.epoch != _epoch) return -ESTALE;
        if (command.object.empty() || command.object.size() > 4096) return -EINVAL;
        std::string object(command.object);
        auto record = _objects.find(object);
        decision next = record == _objects.end() ? decision(_epoch) : record->second;
        int result = -EINVAL;
        switch (command.operation) {
        case decision_operation::reserve:
            result = next.reserve(command.epoch, command.identity);
            break;
        case decision_operation::commit:
            result = next.commit(command.epoch, command.identity, _members, command.verified, _minimum);
            break;
        case decision_operation::begin_delete:
            result = next.begin_delete(command.epoch, _members);
            break;
        case decision_operation::acknowledge_delete:
            result = next.acknowledge_delete(command.epoch, command.member);
            break;
        case decision_operation::acknowledge_publish:
            result = next.acknowledge_publish(command.epoch, command.identity, command.member, _members);
            break;
        case decision_operation::import_record:
            return stage_import(command.epoch, command.object, command.imported_record, std::forward<Accept>(accept));
        }
        if (result == 0) accept(std::move(object), std::move(next));
        return result;
    }

    template <typename Accept>
    int stage_import(uint64_t epoch, std::string_view object, std::string_view encoded, Accept&& accept) const {
        if (!epoch || epoch != _epoch) return -ESTALE;
        if (object.empty() || object.size() > 4096 || encoded.empty() || encoded.front() != 2)
            return -EINVAL;
        auto imported = decision::decode_record(_epoch, _members, encoded);
        if (!imported) return -EINVAL;
        auto existing = _objects.find(std::string(object));
        if (existing != _objects.end())
            return existing->second.encode_record() == encoded ? 0 : -EEXIST;
        accept(std::string(object), std::move(*imported));
        return 0;
    }

    void install(std::string object, decision record) {
        _objects.insert_or_assign(std::move(object), std::move(record));
    }
    std::vector<std::pair<std::string, std::string>> snapshot_records() const {
        std::vector<std::pair<std::string, std::string>> records;
        records.reserve(_objects.size());
        for (const auto& [object, record] : _objects)
            records.emplace_back(object, record.encode_record());
        std::sort(records.begin(), records.end());
        return records;
    }

    bool restore_record(std::string_view object, std::string_view bytes) {
        if (object.empty() || object.size() > 4096) return false;
        auto record = decision::decode_record(_epoch, _members, bytes);
        if (!record) return false;
        return _objects.try_emplace(std::string(object), std::move(*record)).second;
    }


    int apply(const decision_command& command) {
        return stage(command, [this](std::string object, decision record) {
            install(std::move(object), std::move(record));
        });
    }

private:
    uint64_t _epoch;
    std::vector<int32_t> _members;
    size_t _minimum;
    std::unordered_map<std::string, decision> _objects;
};

}
