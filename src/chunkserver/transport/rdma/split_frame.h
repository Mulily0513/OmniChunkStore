#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <endian.h>
#include <limits>
#include <optional>
#include <span>

namespace msg::rdma {

inline constexpr uint8_t split_frame_version = 1;
inline constexpr std::array<uint8_t, 8> split_frame_offer{'O', 'M', 'N', 'I', 'D', 'M', 'A', split_frame_version};

inline bool offers_split_frame(const void* data, size_t size) noexcept {
    return data && size >= split_frame_offer.size() &&
        std::memcmp(data, split_frame_offer.data(), split_frame_offer.size()) == 0;
}

struct split_frame {
    static constexpr uint8_t tag = 2;
    static constexpr uint32_t max_payload_size = 4 * 1024 * 1024;
    static constexpr uint32_t max_field_number = (1u << 29) - 1;

    uint8_t kind{tag};
    uint8_t version{split_frame_version};
    uint16_t metadata_size{};
    uint32_t correlation{};
    uint32_t field{};
    uint32_t payload_size{};
    uint32_t remote_key{};
    uint32_t reserved{};
    uint64_t remote_address{};

    static split_frame encode(uint32_t correlation, uint16_t metadata_size, uint32_t field,
                              uint32_t payload_size, uint64_t address, uint32_t key) noexcept {
        return {.metadata_size = htobe16(metadata_size), .correlation = htobe32(correlation),
                .field = htobe32(field), .payload_size = htobe32(payload_size),
                .remote_key = htobe32(key), .remote_address = htobe64(address)};
    }

    static bool identifies(std::span<const char> bytes) noexcept {
        return !bytes.empty() && static_cast<uint8_t>(bytes.front()) == tag;
    }

    static std::optional<split_frame> decode(std::span<const char> bytes) noexcept {
        if (bytes.size() < sizeof(split_frame)) return std::nullopt;
        split_frame frame;
        std::memcpy(&frame, bytes.data(), sizeof(frame));
        frame.metadata_size = be16toh(frame.metadata_size);
        frame.correlation = be32toh(frame.correlation);
        frame.field = be32toh(frame.field);
        frame.payload_size = be32toh(frame.payload_size);
        frame.remote_key = be32toh(frame.remote_key);
        frame.remote_address = be64toh(frame.remote_address);
        if (frame.kind != tag || frame.version != split_frame_version || frame.reserved ||
            frame.metadata_size != bytes.size() - sizeof(frame) || !frame.field ||
            frame.field > max_field_number || !frame.payload_size || frame.payload_size > max_payload_size ||
            !frame.remote_address ||
            frame.remote_address > std::numeric_limits<uint64_t>::max() - (frame.payload_size - 1))
            return std::nullopt;
        return frame;
    }
};

static_assert(sizeof(split_frame) == 32 && offsetof(split_frame, remote_address) == 24);

} // namespace msg::rdma
