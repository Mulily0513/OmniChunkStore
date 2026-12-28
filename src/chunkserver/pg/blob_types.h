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
#include <string>
#include <string_view>

namespace pg {
inline constexpr auto native_object_namespace_suffix = ".native";
}

namespace immutable {
inline constexpr std::string_view staging_epoch_prefix = ".epoch.";
std::string partition_name(uint64_t pool, uint64_t id, uint64_t staging_epoch = 0);
}

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wwrite-strings"
struct log_xattr {
    constexpr static char *xattr_names[] = {"type", "shard", "pg"};
    constexpr static size_t xattr_count = SPDK_COUNTOF(xattr_names);
    uint32_t shard_id;
    std::string pg;
    blob_type type = blob_type::log;

    static std::optional<log_xattr> parse_xattr(struct spdk_blob *blob) {
        const void *shard_value = nullptr;
        const void *pg_value = nullptr;
        size_t shard_len = 0;
        size_t pg_len = 0;

        if (spdk_blob_get_xattr_value(blob, "shard", &shard_value, &shard_len) != 0 ||
            shard_value == nullptr || shard_len != sizeof(uint32_t) ||
            spdk_blob_get_xattr_value(blob, "pg", &pg_value, &pg_len) != 0 ||
            pg_value == nullptr || pg_len == 0) {
            return std::nullopt;
        }

        uint32_t shard_id = 0;
        std::memcpy(&shard_id, shard_value, sizeof(shard_id));
        return log_xattr{.shard_id = shard_id,
                         .pg = std::string(static_cast<const char *>(pg_value), pg_len)};
    }

    static void get_xattr_value(void *arg, const char *name, const void **value, size_t *value_len) {
        struct log_xattr* ctx = (struct log_xattr*)arg;

        if(!strcmp("type", name))  {
            *value = &(ctx->type);
            *value_len = sizeof(ctx->type);
            return;
        } else if(!strcmp("shard", name)){
            *value = &(ctx->shard_id);
            *value_len = sizeof(ctx->shard_id);
            return;
        } else if(!strcmp("pg", name)){
            *value = ctx->pg.c_str();
            *value_len = ctx->pg.size();
            return;
        }
        *value = NULL;
        *value_len = 0;
    }

    void blob_set_xattr(struct spdk_blob *blob) {
        spdk_blob_set_xattr(blob, "type", &type, sizeof(type));
        spdk_blob_set_xattr(blob, "shard", &shard_id, sizeof(shard_id));
        spdk_blob_set_xattr(blob, "pg", pg.c_str(), pg.size());
    }
};
#pragma GCC diagnostic pop
