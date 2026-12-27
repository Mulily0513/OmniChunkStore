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

#include <map>
#include <optional>
#include <utility>
#include <variant>

using xattr_val_type = std::variant<blob_type, uint32_t, std::string>;

inline std::optional<std::string> read_object_xattr(spdk_blob* blob, const char* name) {
    const void* value = nullptr;
    size_t size = 0;
    if (spdk_blob_get_xattr_value(blob, name, &value, &size) != 0 || !value) {
        return std::nullopt;
    }
    return std::string(static_cast<const char*>(value), size);
}

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wwrite-strings"
struct object_xattr {
    constexpr static char *xattr_names[] = {"type", "shard", "pg", "name", "size", "staging_id"};
    constexpr static size_t xattr_count = SPDK_COUNTOF(xattr_names);
    constexpr static blob_type type = blob_type::object;
    uint32_t shard_id;
    std::string pg;
    std::string obj_name;
    uint32_t logical_size{0};
    std::string staging_id{};

    size_t attribute_count() const { return xattr_count - staging_id.empty(); }

    static std::optional<object_xattr> parse_xattr(spdk_blob* blob) {
        auto shard = read_blob_shard(blob);
        auto pg = read_object_xattr(blob, "pg");
        auto name = read_object_xattr(blob, "name");
        if (!shard || !pg || !name) {
            return std::nullopt;
        }
        // Older object blobs omit logical size.
        uint32_t logical_size = 0;
        const void* value = nullptr;
        size_t size = 0;
        if (spdk_blob_get_xattr_value(blob, "size", &value, &size) == 0 &&
            value && size == sizeof(logical_size)) {
            std::memcpy(&logical_size, value, sizeof(logical_size));
        }
        return object_xattr{.shard_id = *shard, .pg = std::move(*pg),
            .obj_name = std::move(*name), .logical_size = logical_size};
    }

    static void get_xattr_value(void *arg, const char *name, const void **value, size_t *value_len) {
        struct object_xattr* ctx = (struct object_xattr*)arg;

        if(!strcmp("type", name))  {
            *value = &(object_xattr::type);
            *value_len = sizeof(object_xattr::type);
            return;
        } else if(!strcmp("shard", name)){
            *value = &(ctx->shard_id);
            *value_len = sizeof(ctx->shard_id);
            return;
        } else if(!strcmp("pg", name)){
            *value = ctx->pg.c_str();
            *value_len = ctx->pg.size();
            return;
        } else if(!strcmp("name", name)){
            *value = ctx->obj_name.c_str();
            *value_len = ctx->obj_name.size();
            return;
        } else if(!strcmp("size", name)){
            *value = &(ctx->logical_size);
            *value_len = sizeof(ctx->logical_size);
            return;
        } else if (!strcmp("staging_id", name)) {
            *value = ctx->staging_id.data();
            *value_len = ctx->staging_id.size();
            return;
        }
        *value = NULL;
        *value_len = 0;
    }

    int blob_set_xattr(struct spdk_blob *blob) {
        // Change a pooled blob's type last. On allocation failure it remains
        // a free blob, never an object with missing name/placement metadata.
        for (size_t i = 1; i < attribute_count(); ++i) {
            const void* value = nullptr;
            size_t length = 0;
            get_xattr_value(this, xattr_names[i], &value, &length);
            int rc = spdk_blob_set_xattr(blob, xattr_names[i], value, length);
            if (rc) return rc;
        }
        if (staging_id.empty()) {
            const auto rc = spdk_blob_remove_xattr(blob, "staging_id");
            if (rc && rc != -ENOENT) return rc;
        }
        return spdk_blob_set_xattr(blob, "type", &type, sizeof(type));
    }
};

struct object_snap_xattr {
    constexpr static char *xattr_names[] = {"type", "shard", "pg", "name", "snap_name"};
    constexpr static size_t xattr_count = SPDK_COUNTOF(xattr_names);
    constexpr static blob_type type = blob_type::object_snap;
    uint32_t shard_id;
    std::string pg;
    std::string obj_name;
    std::string snap_name;

    static std::optional<object_snap_xattr> parse_xattr(spdk_blob* blob) {
        auto shard = read_blob_shard(blob);
        auto pg = read_object_xattr(blob, "pg");
        auto name = read_object_xattr(blob, "name");
        auto snap_name = read_object_xattr(blob, "snap_name");
        if (!shard || !pg || !name || !snap_name) {
            return std::nullopt;
        }
        return object_snap_xattr{.shard_id = *shard, .pg = std::move(*pg),
            .obj_name = std::move(*name), .snap_name = std::move(*snap_name)};
    }

    static void get_xattr_value(void *arg, const char *name, const void **value, size_t *value_len) {
        struct object_snap_xattr* ctx = (struct object_snap_xattr*)arg;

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
        } else if(!strcmp("name", name)){
            *value = ctx->obj_name.c_str();
            *value_len = ctx->obj_name.size();
            return;
        } else if(!strcmp("snap_name", name)){
            *value = ctx->snap_name.c_str();
            *value_len = ctx->snap_name.size();
            return;
        }
        *value = NULL;
        *value_len = 0;
    }

    void blob_set_xattr(struct spdk_blob *blob) {
        spdk_blob_set_xattr(blob, "type", &type, sizeof(type));
        spdk_blob_set_xattr(blob, "shard", &shard_id, sizeof(shard_id));
        spdk_blob_set_xattr(blob, "pg", pg.c_str(), pg.size());
        spdk_blob_set_xattr(blob, "name", pg.c_str(), pg.size());
        spdk_blob_set_xattr(blob, "snap_name", snap_name.c_str(), snap_name.size());
    }
};

struct object_recover_xattr {
    constexpr static char *xattr_names[] = {"type", "shard", "pg", "name"};
    constexpr static size_t xattr_count = SPDK_COUNTOF(xattr_names);
    constexpr static blob_type type = blob_type::object_recover;
    uint32_t shard_id;
    std::string pg;
    std::string obj_name;

    static std::optional<object_recover_xattr> parse_xattr(spdk_blob* blob) {
        auto shard = read_blob_shard(blob);
        auto pg = read_object_xattr(blob, "pg");
        auto name = read_object_xattr(blob, "name");
        if (!shard || !pg || !name) {
            return std::nullopt;
        }
        return object_recover_xattr{.shard_id = *shard, .pg = std::move(*pg),
            .obj_name = std::move(*name)};
    }

    static void get_xattr_value(void *arg, const char *name, const void **value, size_t *value_len) {
        struct object_recover_xattr* ctx = (struct object_recover_xattr*)arg;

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
        } else if(!strcmp("name", name)){
            *value = ctx->obj_name.c_str();
            *value_len = ctx->obj_name.size();
            return;
        }
        *value = NULL;
        *value_len = 0;
    }

    void blob_set_xattr(struct spdk_blob *blob) {
        spdk_blob_set_xattr(blob, "type", &type, sizeof(type));
        spdk_blob_set_xattr(blob, "shard", &shard_id, sizeof(shard_id));
        spdk_blob_set_xattr(blob, "pg", pg.c_str(), pg.size());
        spdk_blob_set_xattr(blob, "name", pg.c_str(), pg.size());
    }
};
#pragma GCC diagnostic pop
