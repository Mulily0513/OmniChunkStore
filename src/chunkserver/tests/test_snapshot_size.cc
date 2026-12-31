// SPDX-License-Identifier: MulanPSL-2.0
#include "pg/mutable/raftgroup/snapshot_metadata.h"

#include <cassert>
#include <cerrno>
#include <cstdio>
#include <string>

int main() {
    using namespace omnistore::raft_snapshot;
    const std::string full_payload(object_unit_size, 'a');

    for (uint32_t expected : {0u, 2090u, 65536u, object_unit_size}) {
        object_data_info data_info;
        data_info.set_obj_name("obj");
        data_info.set_data(full_payload);
        data_info.set_logical_size(expected);
        uint32_t decoded = 99;
        assert(decode_object_size(data_info, &decoded) == 0);
        assert(decoded == expected);

        object_check_info check_info;
        check_info.set_obj_name("obj");
        check_info.set_exist(true);
        check_info.set_logical_size(expected);
        std::optional<uint32_t> check_size;
        assert(decode_check_size(check_info, &check_size) == 0);
        assert(check_size.has_value() && *check_size == expected);
    }

    object_data_info missing_data_size;
    missing_data_size.set_obj_name("legacy");
    missing_data_size.set_data(full_payload);
    uint32_t decoded = 123;
    assert(decode_object_size(missing_data_size, &decoded) == -EPROTO);
    assert(decoded == 123);

    object_data_info oversized;
    oversized.set_obj_name("too-big");
    oversized.set_data(full_payload);
    oversized.set_logical_size(object_unit_size + 1);
    assert(decode_object_size(oversized, &decoded) == -EINVAL);

    object_data_info wrong_buf_len;
    wrong_buf_len.set_obj_name("short");
    wrong_buf_len.set_data("short");
    wrong_buf_len.set_logical_size(5);
    assert(decode_object_size(wrong_buf_len, &decoded) == -EINVAL);

    object_check_info missing_check_absent;
    missing_check_absent.set_obj_name("absent");
    missing_check_absent.set_exist(false);
    std::optional<uint32_t> check_size = 7;
    assert(decode_check_size(missing_check_absent, &check_size) == 0);
    assert(!check_size.has_value());

    object_check_info missing_check_present;
    missing_check_present.set_obj_name("legacy-present");
    missing_check_present.set_exist(true);
    assert(decode_check_size(missing_check_present, &check_size) == -EPROTO);

    object_check_info oversized_check;
    oversized_check.set_obj_name("too-big");
    oversized_check.set_exist(true);
    oversized_check.set_logical_size(object_unit_size + 1);
    assert(decode_check_size(oversized_check, &check_size) == -EINVAL);

    std::puts("test_snapshot_size passed");
    return 0;
}
