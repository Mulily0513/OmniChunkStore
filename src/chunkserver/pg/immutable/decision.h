#pragma once

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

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
        _state = state::committed;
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
};

enum class decision_operation { reserve, commit, begin_delete, acknowledge_delete };

struct decision_command {
    decision_operation operation;
    uint64_t epoch;
    std::string_view object;
    decision_identity identity{};
    std::span<const int32_t> verified{};
    int32_t member{};
};

class decision_table {
public:
    decision_table(uint64_t epoch, std::span<const int32_t> members, size_t minimum)
      : _epoch(epoch), _members(members.begin(), members.end()), _minimum(minimum) {}

    decision::state status(std::string_view object) const {
        const auto record = _objects.find(std::string(object));
        return record == _objects.end() ? decision::state::absent : record->second.status();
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
        }
        if (result == 0) accept(std::move(object), std::move(next));
        return result;
    }

    void install(std::string object, decision record) {
        _objects.insert_or_assign(std::move(object), std::move(record));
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
