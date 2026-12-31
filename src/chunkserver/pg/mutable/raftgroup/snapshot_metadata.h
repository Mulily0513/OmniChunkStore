// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include "transport/generated/raft_msg.pb.h"

#include <cerrno>
#include <cstdint>
#include <optional>

namespace omnistore::raft_snapshot {

static constexpr uint32_t object_unit_size = 4 * 1024 * 1024;

inline int decode_object_size(const object_data_info& object, uint32_t* logical_size) {
    if (!logical_size || object.data().size() != object_unit_size)
        return -EINVAL;
    if (object.size_metadata_case() != object_data_info::kLogicalSize)
        return -EPROTO;
    if (object.logical_size() > object_unit_size)
        return -EINVAL;
    *logical_size = object.logical_size();
    return 0;
}

inline int decode_check_size(const object_check_info& object, std::optional<uint32_t>* follower_size) {
    if (!follower_size)
        return -EINVAL;
    if (!object.exist()) {
        *follower_size = std::nullopt;
        return 0;
    }
    if (object.size_metadata_case() != object_check_info::kLogicalSize)
        return -EPROTO;
    if (object.logical_size() > object_unit_size)
        return -EINVAL;
    *follower_size = object.logical_size();
    return 0;
}

} // namespace omnistore::raft_snapshot
