#pragma once

#include "decision_store.h"

#include <cstring>

namespace immutable {

class decision_state_machine final : public state_machine {
public:
    explicit decision_state_machine(std::shared_ptr<decision_store> store) : _store(std::move(store)) {}

    void apply(std::shared_ptr<const raft::entry> entry, state_machine_apply* done) override {
        if (entry->type == RAFT_LOGTYPE_NOOP && entry->metadata.empty() && entry->payload.empty())
            return done->complete(0);
        _store->apply(*entry, done);
    }

    bool has_snapshot() const override { return !_outgoing.empty(); }

    void create_snapshot(stm_complete done, void* arg) override {
        if (has_snapshot()) return done(arg, -EBUSY);
        _outgoing = _store->snapshot_records();
        for (auto& [object, _] : _outgoing) object.insert(0, "o");
        auto manifest = std::to_string(_outgoing.size());
        if (auto seal = _store->snapshot_migration_seal()) {
            manifest.push_back('\n');
            manifest.append(*seal);
        }
        _outgoing.emplace_back("manifest", std::move(manifest));
        _cursor = 0;
        done(arg, 0);
    }

    void delete_snapshot(stm_complete done, void* arg) override {
        _outgoing.clear();
        _cursor = 0;
        done(arg, 0);
    }

    std::vector<std::string> snapshot_names(size_t limit) const override {
        std::vector<std::string> names;
        const auto count = std::min(limit, _outgoing.size() - _cursor);
        names.reserve(count);
        for (size_t offset = 0; offset < count; ++offset) names.push_back(_outgoing[_cursor + offset].first);
        return names;
    }

    const std::string* next_snapshot_name() const override {
        return _cursor < _outgoing.size() ? &_outgoing[_cursor].first : nullptr;
    }

    void read_snapshot_next(char* buffer, stm_complete done, void* arg) override {
        if (!next_snapshot_name()) return done(arg, -ENOENT);
        const auto& value = _outgoing[_cursor++].second;
        const auto size = value.size();
        if (size > UINT16_MAX) return done(arg, -E2BIG);
        buffer[0] = static_cast<char>(size & 0xff);
        buffer[1] = static_cast<char>(size >> 8);
        std::memcpy(buffer + 2, value.data(), size);
        done(arg, 0);
    }

    void read_snapshot_object(const std::string&, char*, size_t, stm_complete done, void* arg) override {
        done(arg, -ENOENT);
    }

    int prepare_snapshot_install(raft_index_t index, raft_term_t term) override {
        if (index <= 0 || term <= 0) return -EINVAL;
        if (_receive_index != index || _receive_term != term) {
            _expected_records.reset();
            _expected_seal.reset();
        }
        _receive_index = index;
        _receive_term = term;
        return 0;
    }

    void install_snapshot_object(const std::string& name, char* buffer, size_t length,
                                 stm_complete done, void* arg) override {
        if (!_receive_index || length < 2) return done(arg, -EINVAL);
        const size_t size = static_cast<unsigned char>(buffer[0]) |
                            (static_cast<size_t>(static_cast<unsigned char>(buffer[1])) << 8);
        if (!size || size > length - 2) return done(arg, -EINVAL);
        const std::string_view value(buffer + 2, size);
        if (name == "manifest") {
            const auto separator = value.find('\n');
            const auto count_text = value.substr(0, separator);
            std::optional<std::string> seal;
            if (separator != std::string_view::npos) {
                const auto bytes = value.substr(separator + 1);
                if (bytes.size() != 41 || bytes.front() != '\x03') return done(arg, -EINVAL);
                seal.emplace(bytes);
            }
            size_t count{};
            const auto end = count_text.data() + count_text.size();
            const auto parsed = std::from_chars(count_text.data(), end, count);
            if (parsed.ec != std::errc{} || parsed.ptr != end ||
                (_expected_records && (*_expected_records != count || _expected_seal != seal)))
                return done(arg, -EINVAL);
            _expected_records = count;
            _expected_seal = std::move(seal);
            return done(arg, 0);
        }
        if (!name.starts_with('o')) return done(arg, -EINVAL);
        _store->stage_snapshot_record(_receive_index, _receive_term, std::string_view(name).substr(1), value,
          [done = std::move(done), arg](int rc) { done(arg, rc); });
    }

    void finish_snapshot_install(raft_index_t index, raft_term_t term, stm_complete done, void* arg) override {
        if (index != _receive_index || term != _receive_term || !_expected_records) return done(arg, -EINVAL);
        _store->publish_snapshot(index, term, *_expected_records,
          [done = std::move(done), arg](int rc) { done(arg, rc); }, _expected_seal);
    }

private:
    std::shared_ptr<decision_store> _store;
    std::vector<std::pair<std::string, std::string>> _outgoing;
    size_t _cursor{};
    raft_index_t _receive_index{};
    raft_term_t _receive_term{};
    std::optional<size_t> _expected_records;
    std::optional<std::string> _expected_seal;
};

}
