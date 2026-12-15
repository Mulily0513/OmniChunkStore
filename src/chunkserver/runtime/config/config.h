/* Copyright (c) 2026 OmniStore contributors.
 * omnistore is licensed under Mulan PSL v2.
 */

#pragma once

#include <string>
#include <cstdint>
#include <cerrno>
#include <map>
#include <utility>
#include <vector>
#include <optional>

#include <boost/property_tree/ptree.hpp>

namespace chunkserver::config {

// Load the ChunkServer JSON configuration without coupling file parsing to
// the OSD lifecycle and SPDK startup code.
bool load_json(const std::string& path,
               boost::property_tree::ptree& tree,
               std::string& error);

// Owned by the configuration synchronization thread. Component callbacks
// validate before publication and return the values that actually took effect.
class snapshot_state {
public:
    using values = std::map<std::string, std::string>;

    template<class Apply>
    int receive(int64_t revision, const values& desired, Apply&& apply) {
        if (revision < 0 || revision < _received) return -ESTALE;
        if (revision == _received && !_error) return 0;
        _received = revision;
        auto candidate = _effective;
        _error = std::forward<Apply>(apply)(candidate);
        if (_error) return _error;
        _effective = std::move(candidate);
        _pending.clear();
        for (const auto& [key, value] : desired) {
            const auto actual = _effective.find(key);
            if (actual == _effective.end() || actual->second != value) _pending.push_back(key);
        }
        if (_pending.empty()) _applied = revision;
        return 0;
    }

    int64_t received() const noexcept { return _received; }
    int64_t applied() const noexcept { return _applied; }
    const values& effective() const noexcept { return _effective; }
    const std::vector<std::string>& pending() const noexcept { return _pending; }

private:
    int64_t _received{-1};
    int64_t _applied{-1};
    int _error{};
    values _effective;
    std::vector<std::string> _pending;
};

std::optional<uint64_t> validate_unsigned(const char* daemon, const char* key, const std::string& value);

std::optional<std::string> read_state(const std::string& path);
bool write_state(const std::string& path, const std::string& data);

}  // namespace chunkserver::config
