/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#pragma once

#include "localstore/core/blob_types.h"

#include <optional>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wwrite-strings"
template<blob_type Type>
struct kv_blob_xattr {
    constexpr static char* xattr_names[] = {"type", "shard"};
    constexpr static size_t xattr_count = SPDK_COUNTOF(xattr_names);
    constexpr static blob_type type = Type;
    uint32_t shard_id;

    static void get_xattr_value(void* arg, const char* name, const void** value, size_t* len) {
        const auto* ctx = static_cast<const kv_blob_xattr*>(arg);
        if (!std::strcmp(name, "type")) {
            *value = &type;
            *len = sizeof(type);
        } else if (!std::strcmp(name, "shard")) {
            *value = &ctx->shard_id;
            *len = sizeof(ctx->shard_id);
        } else {
            *value = nullptr;
            *len = 0;
        }
    }
};

using kv_xattr = kv_blob_xattr<blob_type::kv>;
using kv_checkpoint_new_xattr = kv_blob_xattr<blob_type::kv_checkpoint_new>;
#pragma GCC diagnostic pop
