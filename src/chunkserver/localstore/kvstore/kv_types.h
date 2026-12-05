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
struct kv_xattr {
    constexpr static char *xattr_names[] = {"type", "shard"};
    constexpr static size_t xattr_count = SPDK_COUNTOF(xattr_names);
    constexpr static blob_type type = blob_type::kv;
    uint32_t shard_id;

    static void get_xattr_value(void *arg, const char *name, const void **value, size_t *value_len) {
        struct kv_xattr* ctx = (struct kv_xattr*)arg;

        if(!strcmp("type", name))  {
            *value = &(ctx->type);
            *value_len = sizeof(ctx->type);
            return;
        } else if(!strcmp("shard", name)){
            *value = &(ctx->shard_id);
            *value_len = sizeof(ctx->shard_id);
            return;
        }
        *value = NULL;
        *value_len = 0;
    }

    void blob_set_xattr(struct spdk_blob *blob) {
        spdk_blob_set_xattr(blob, "type", &type, sizeof(type));
        spdk_blob_set_xattr(blob, "shard", &shard_id, sizeof(shard_id));
    }
};

struct kv_checkpoint_xattr {
    constexpr static char *xattr_names[] = {"type", "shard"};
    constexpr static size_t xattr_count = SPDK_COUNTOF(xattr_names);
    constexpr static blob_type type = blob_type::kv_checkpoint;
    uint32_t shard_id;

    static void get_xattr_value(void *arg, const char *name, const void **value, size_t *value_len) {
        struct kv_checkpoint_xattr* ctx = (struct kv_checkpoint_xattr*)arg;

        if(!strcmp("type", name))  {
            *value = &(ctx->type);
            *value_len = sizeof(ctx->type);
            return;
        } else if(!strcmp("shard", name)){
            *value = &(ctx->shard_id);
            *value_len = sizeof(ctx->shard_id);
            return;
        }
        *value = NULL;
        *value_len = 0;
    }

    void blob_set_xattr(struct spdk_blob *blob) {
        spdk_blob_set_xattr(blob, "type", &type, sizeof(type));
        spdk_blob_set_xattr(blob, "shard", &shard_id, sizeof(shard_id));
    }
};

struct kv_checkpoint_new_xattr {
    constexpr static char *xattr_names[] = {"type", "shard"};
    constexpr static size_t xattr_count = SPDK_COUNTOF(xattr_names);
    constexpr static blob_type type = blob_type::kv_checkpoint_new;
    uint32_t shard_id;

    static void get_xattr_value(void *arg, const char *name, const void **value, size_t *value_len) {
        struct kv_checkpoint_new_xattr* ctx = (struct kv_checkpoint_new_xattr*)arg;

        if(!strcmp("type", name))  {
            *value = &(ctx->type);
            *value_len = sizeof(ctx->type);
            return;
        } else if(!strcmp("shard", name)){
            *value = &(ctx->shard_id);
            *value_len = sizeof(ctx->shard_id);
            return;
        }
        *value = NULL;
        *value_len = 0;
    }

    void blob_set_xattr(struct spdk_blob *blob) {
        spdk_blob_set_xattr(blob, "type", &type, sizeof(type));
        spdk_blob_set_xattr(blob, "shard", &shard_id, sizeof(shard_id));
    }
};
#pragma GCC diagnostic pop
