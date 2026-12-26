#pragma once

#include <spdk/crc32.h>
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

namespace immutable::checksum {
inline constexpr uint32_t format = 2;
inline constexpr uint32_t block_size = 32 * 1024;
inline constexpr uint32_t max_size = 4 * 1024 * 1024;
inline constexpr uint32_t entry_size = 4;

inline constexpr uint32_t encoded_size(uint32_t size) {
    return ((size + block_size - 1) / block_size) * entry_size;
}

inline uint32_t crc32c(std::string_view data) {
    if (data.empty()) return 0;
    if (data.size() < sizeof(uint64_t)) {
        alignas(uint64_t) char aligned[sizeof(uint64_t)];
        std::memcpy(aligned, data.data(), data.size());
        return spdk_crc32c_nvme(aligned, data.size(), 0);
    }
    return spdk_crc32c_nvme(data.data(), data.size(), 0);
}

inline bool verify(std::string_view data, std::string_view entries) {
    if (data.size() > max_size || encoded_size(data.size()) != entries.size()) return false;
    while (!data.empty()) {
        const auto bytes = std::min<size_t>(data.size(), block_size);
        auto crc = crc32c(data.substr(0, bytes));
        for (const auto byte : entries.substr(0, entry_size)) {
            if (static_cast<unsigned char>(byte) != (crc & 0xff)) return false;
            crc >>= 8;
        }
        data.remove_prefix(bytes);
        entries.remove_prefix(entry_size);
    }
    return true;
}

inline std::string encode(std::string_view data) {
    std::string result;
    result.reserve(encoded_size(data.size()));
    while (!data.empty()) {
        const auto count = std::min<size_t>(data.size(), block_size);
        auto crc = crc32c(data.substr(0, count));
        for (uint32_t index = 0; index < entry_size; ++index) {
            result.push_back(static_cast<char>(crc & 0xff));
            crc >>= 8;
        }
        data.remove_prefix(count);
    }
    return result;
}

struct range {
    uint32_t start{};
    uint32_t bytes{};
    uint32_t skip{};
    uint32_t length{};
};

inline range cover(uint32_t size, uint64_t offset, uint64_t length) {
    if (offset >= size || !length) return {};
    const auto count = static_cast<uint32_t>(std::min<uint64_t>(length, size - offset));
    const auto end = static_cast<uint32_t>(offset) + count;
    const auto start = static_cast<uint32_t>(offset) / block_size * block_size;
    const auto aligned_end = std::min(size, (end + block_size - 1) / block_size * block_size);
    return {start, aligned_end - start, static_cast<uint32_t>(offset) - start, count};
}
}
