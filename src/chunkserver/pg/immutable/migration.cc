#include "migration.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <vector>

namespace immutable::migration {
namespace {
using state = osd::immutable_record;

int verify(const osd::immutable_config& source, ChunkID id, uint32_t format, uint32_t slot, const source_record& item) {
    if (item.osd != source.members(slot)) return -ESTALE;
    if (!item.record) return item.payload.empty() ? 0 : -EILSEQ;
    const auto& record = *item.record;
    if (const auto rc = validate_native_record(record, source.epoch(), id, format)) return rc;
    if (record.state() == state::MIGRATED && !(source.format() & activated_config_bit)) return -EILSEQ;
    if (record.size() != item.payload.size() || !checksum::verify(item.payload, record.crc32c_le())) return -EILSEQ;
    if (record.state() == state::DELETED) return record.attempt_id().empty() ? 0 : -EILSEQ;
    if (record.state() == state::COMMITTED) {
        const auto& members = source.members();
        const auto& certified = record.prepared_osds();
        const auto width = source.has_erasure() ? members.size() : 2;
        if (certified.size() != width || std::any_of(certified.begin(), certified.end(), [&](int osd) {
            return std::find(members.begin(), members.end(), osd) == members.end();
        })) return -EILSEQ;
    }
    if (source.has_erasure()) {
        const auto& layout = source.erasure();
        const auto& fragment = record.fragment();
        const auto size = fragment.original_size();
        if (fragment.slot() != slot || fragment.layout_version() != layout.version() ||
            size > checksum::max_size || fragment.content_id().size() != erasure::content_id_size ||
            record.size() != (size + layout.data() - 1) / layout.data()) return -EILSEQ;
    }
    return 0;
}
}

int merge(const osd::immutable_config& source, ChunkID id, std::span<const source_record> records,
          std::span<const std::string_view> reclaimed_attempts, merged_chunk& result) {
    if (!id || records.empty() || records.size() != static_cast<size_t>(source.members_size()) ||
        !valid_config(source, records.front().osd)) return -EINVAL;
    if (std::any_of(reclaimed_attempts.begin(), reclaimed_attempts.end(), [](auto attempt) {
        return attempt.size() != attempt_id_size;
    })) return -EILSEQ;
    const auto config_format = source.format() & ~config_state_bits;
    const auto format = source.has_erasure() ? erasure_record_format :
        config_format == quorum_config_format ? quorum_record_format : native_record_format;
    merged_chunk candidate;
    const state* deleted = nullptr;
    for (uint32_t slot = 0; slot < records.size(); ++slot) {
        if (const auto rc = verify(source, id, format, slot, records[slot])) return rc;
        if (const auto* record = records[slot].record; record && record->state() == state::DELETED) deleted = record;
    }
    if (deleted) {
        candidate.result = merged_chunk::action::tombstone;
        candidate.witness = deleted;
        result = candidate;
        return 0;
    }

    const state* identity = nullptr;
    for (uint32_t slot = 0; slot < records.size(); ++slot) {
        const auto& item = records[slot];
        const auto* record = item.record;
        if (!record || std::find(reclaimed_attempts.begin(), reclaimed_attempts.end(), record->attempt_id()) !=
                       reclaimed_attempts.end()) continue;
        if (identity && (identity->attempt_id() != record->attempt_id() || identity->size() != record->size())) return -EILSEQ;
        if (source.has_erasure()) {
            const auto& fragment = record->fragment();
            if (identity && (identity->fragment().content_id() != fragment.content_id() ||
                             identity->fragment().original_size() != fragment.original_size())) return -EILSEQ;
            const auto index = candidate.fragment_count++;
            candidate.slots[index] = slot;
            candidate.fragments[index] = item.payload;
        } else {
            if (identity && candidate.replicated_payload != item.payload) return -EILSEQ;
            candidate.replicated_payload = item.payload;
        }
        if (!identity) identity = record;
        if (!candidate.witness && record->state() != state::PREPARED) candidate.witness = record;
    }
    if (!candidate.witness) candidate = {};
    else {
        if (source.has_erasure() && candidate.fragment_count < source.erasure().data()) return -ENODATA;
        candidate.result = merged_chunk::action::data;
    }
    result = candidate;
    return 0;
}

int materialize_fragment(const osd::ec_layout& layout, const merged_chunk& chunk, uint32_t target, std::span<char> output) {
    const auto data = layout.data(), parity = layout.parity(), width = data + parity;
    if (layout.version() != 1 || !erasure::supported(data, parity) || chunk.result != merged_chunk::action::data || !chunk.witness ||
        !chunk.witness->has_fragment() || chunk.fragment_count < data || chunk.fragment_count > width || target >= width ||
        output.size() != chunk.witness->size()) return -EINVAL;
    std::array<uint32_t, erasure::max_slots> slots{};
    std::array<std::string_view, erasure::max_slots> fragments{};
    std::optional<std::string_view> existing;
    size_t count{};
    uint32_t present{};
    for (size_t index = 0; index < chunk.fragment_count; ++index) {
        const auto slot = chunk.slots[index];
        if (slot >= width || (present & (1U << slot)) || chunk.fragments[index].size() != output.size()) return -EINVAL;
        present |= 1U << slot;
        if (slot == target) existing = chunk.fragments[index];
        else if (count < data) {
            slots[count] = slot;
            fragments[count++] = chunk.fragments[index];
        }
    }
    auto reconstructed = target;
    if (count < data) {
        if (!existing || count != data - 1) return -EINVAL;
        slots[count] = target;
        fragments[count++] = *existing;
        for (reconstructed = 0; present & (1U << reconstructed); ++reconstructed) {}
    }
    const auto& fragment = chunk.witness->fragment();
    std::vector<char> verified(output.size());
    const auto rc = erasure::reconstruct_verified(data, parity, std::span(slots).first(count),
        std::span(fragments).first(count), reconstructed, verified, fragment.original_size(), fragment.content_id());
    if (rc) return rc;
    if (reconstructed == target) std::copy(verified.begin(), verified.end(), output.begin());
    else std::copy(existing->begin(), existing->end(), output.begin());
    return 0;
}
}
