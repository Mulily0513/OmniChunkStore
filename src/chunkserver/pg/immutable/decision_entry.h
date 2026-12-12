#pragma once

#include "decision.h"

#include <optional>

namespace immutable {

inline std::optional<std::string> encode_decision(const decision_command& command) {
    constexpr size_t max_receipts = 1024;
    const auto operation = static_cast<unsigned>(command.operation);
    const bool importing = command.operation == decision_operation::import_record;
    if (operation > static_cast<unsigned>(decision_operation::import_record) ||
        command.object.empty() || command.object.size() > 4096 || command.verified.size() > max_receipts ||
        command.member < 0 || std::any_of(command.verified.begin(), command.verified.end(),
            [](int32_t member) { return member <= 0; })) return std::nullopt;
    std::string bytes;
    if (importing && (command.imported_record.size() < 38 || command.imported_record.size() > 38 + 4 * max_receipts ||
                      command.member != 0 || !command.verified.empty())) return std::nullopt;
    if (!importing && !command.imported_record.empty()) return std::nullopt;
    auto append = [&bytes](uint64_t value, size_t width) {
        for (size_t offset = 0; offset < width; ++offset) {
            bytes.push_back(static_cast<char>((value >> (offset * 8)) & 0xff));
        }
    };
    append(importing ? 2 : 1, 1);
    append(operation, 1);
    append(command.epoch, 8);
    append(command.object.size(), 2);
    bytes.append(command.object);
    if (importing) {
        bytes.append(command.imported_record);
        return bytes;
    }
    append(command.identity.size, 4);
    bytes.append(reinterpret_cast<const char*>(command.identity.digest.data()), command.identity.digest.size());
    append(static_cast<uint32_t>(command.member), 4);
    append(command.verified.size(), 2);
    for (auto member : command.verified) append(static_cast<uint32_t>(member), 4);
    return bytes;
}

template <typename Apply>
inline std::optional<int> decode_decision(std::string_view bytes, Apply&& apply) {
    auto read = [&bytes](size_t width) {
        uint64_t value = 0;
        for (size_t offset = 0; offset < width; ++offset) {
            value |= static_cast<uint64_t>(static_cast<unsigned char>(bytes[offset])) << (offset * 8);
        }
        bytes.remove_prefix(width);
        return value;
    };
    constexpr size_t prefix_size = 12;
    constexpr size_t suffix_size = 42;
    if (bytes.size() < prefix_size) return std::nullopt;
    const auto version = read(1);
    const auto operation = read(1);
    const bool importing = operation == static_cast<unsigned>(decision_operation::import_record);
    if ((importing && version != 2) || (!importing && (version != 1 ||
        operation > static_cast<unsigned>(decision_operation::acknowledge_publish)))) return std::nullopt;
    const auto epoch = read(8);
    const auto object_size = read(2);
    if (!object_size || object_size > 4096 || bytes.size() < object_size + (importing ? 38 : suffix_size)) return std::nullopt;
    decision_command command{static_cast<decision_operation>(operation), epoch, bytes.substr(0, object_size)};
    bytes.remove_prefix(object_size);
    if (importing) {
        if (bytes.size() > 38 + 4 * 1024 || (bytes.size() - 38) % 4 != 0) return std::nullopt;
        command.imported_record = bytes;
        return apply(command);
    }
    command.identity.size = static_cast<uint32_t>(read(4));
    for (auto& byte : command.identity.digest) byte = static_cast<uint8_t>(read(1));
    const auto member = read(4);
    if (member > INT32_MAX) return std::nullopt;
    command.member = static_cast<int32_t>(member);
    const auto count = read(2);
    if (count > 1024 || bytes.size() != count * 4) return std::nullopt;
    std::vector<int32_t> receipts;
    receipts.reserve(count);
    for (size_t index = 0; index < count; ++index) {
        const auto receipt = read(4);
        if (!receipt || receipt > INT32_MAX) return std::nullopt;
        receipts.push_back(static_cast<int32_t>(receipt));
    }
    command.verified = receipts;
    return apply(command);
}

inline std::optional<int> apply_decision_entry(decision_table& table, std::string_view bytes) {
    return decode_decision(bytes, [&table](const decision_command& command) {
        return table.apply(command);
    });
}

}
