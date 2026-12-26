#pragma once

#include <cstdint>
#include <span>
#include <string_view>

namespace immutable::erasure {
inline constexpr uint32_t max_slots = 10;
inline constexpr uint32_t content_id_size = 32;

constexpr bool supported(uint32_t data, uint32_t parity) {
    return (data == 2 && parity == 1) || ((data == 4 || data == 8) && parity == 2);
}

int reconstruct(uint32_t data, uint32_t parity, std::span<const uint32_t> slots,
                std::span<const std::string_view> sources, uint32_t missing, std::span<char> output);
int reconstruct_verified(uint32_t data, uint32_t parity, std::span<const uint32_t> slots,
                         std::span<const std::string_view> sources, uint32_t missing, std::span<char> output,
                         uint32_t original_size, std::string_view content_id);
}
