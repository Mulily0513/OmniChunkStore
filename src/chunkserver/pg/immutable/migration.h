#pragma once

#include "erasure.h"
#include "pg.h"
#include <array>

namespace immutable::migration {
struct source_record {
    int osd{};
    const osd::immutable_record* record{};
    std::string_view payload;
};

struct merged_chunk {
    enum class action { discard, tombstone, data };
    action result{};
    const osd::immutable_record* witness{};
    std::string_view replicated_payload;
    std::array<uint32_t, erasure::max_slots> slots{};
    std::array<std::string_view, erasure::max_slots> fragments{};
    uint32_t fragment_count{};
};

int merge(const osd::immutable_config& source, ChunkID id, std::span<const source_record> records,
          std::span<const std::string_view> reclaimed_attempts, merged_chunk& result);
int materialize_fragment(const osd::ec_layout&, const merged_chunk&, uint32_t target_slot, std::span<char> output);
}
