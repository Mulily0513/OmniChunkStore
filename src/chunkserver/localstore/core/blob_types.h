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

#include <spdk/blob.h>
#include <spdk/log.h>
#include <spdk/string.h>
#include <spdk/util.h>

#include <cstring>
#include <optional>
#include <string>

struct omnistore_blob {
    struct spdk_blob* blob   = nullptr;
    spdk_blob_id      blobid = 0;
};

inline std::optional<uint32_t> read_blob_shard(spdk_blob* blob) {
    const void* value = nullptr;
    size_t size = 0;
    uint32_t shard;
    if (spdk_blob_get_xattr_value(blob, "shard", &value, &size) != 0 ||
        !value || size != sizeof(shard)) {
        return std::nullopt;
    }
    std::memcpy(&shard, value, sizeof(shard));
    return shard;
}

enum class blob_type : uint32_t {
  log = 0,
  object = 1,
  object_snap = 2,
  object_recover = 3,
  kv = 4,
  kv_checkpoint = 5,
  kv_checkpoint_new = 6,
  super_blob = 7,
  free = 8,
  immutable_pg = 9,
  immutable_decision_log = 10,
};

inline std::string type_string(const blob_type& type) {
  switch (type) {
    case blob_type::log:
      return "blob_type::log";
    case blob_type::object:
      return "blob_type::object";
    case blob_type::object_snap:
      return "blob_type::object_snap";
    case blob_type::object_recover:
      return "blob_type::object_recover";
    case blob_type::kv:
      return "blob_type::kv";
    case blob_type::kv_checkpoint:
      return "blob_type::kv_checkpoint";
    case blob_type::kv_checkpoint_new:
      return "blob_type::kv_checkpoint_new";
    case blob_type::super_blob:
      return "blob_type::super_blob";
    case blob_type::free:
      return "blob_type::free";
    case blob_type::immutable_pg:
      return "blob_type::immutable_pg";
    case blob_type::immutable_decision_log:
      return "blob_type::immutable_decision_log";
    default:
      return "blob_type::unknown";
  }
}

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wwrite-strings"
struct super_xattr {
    constexpr static char *xattr_names[] = {"type"};
    constexpr static size_t xattr_count = SPDK_COUNTOF(xattr_names);
    constexpr static blob_type type = blob_type::super_blob;

    static void get_xattr_value(void *arg, const char *name, const void **value, size_t *value_len) {
        struct super_xattr* ctx = (struct super_xattr*)arg;

        if(!strcmp("type", name))  {
            *value = &(ctx->type);
            *value_len = sizeof(ctx->type);
            return;
        }
        *value = NULL;
        *value_len = 0;
    }

    void blob_set_xattr(struct spdk_blob *blob) {
        spdk_blob_set_xattr(blob, "type", &type, sizeof(type));
    }
};

/**
 * free blob是给pool用的，全局只有一个pool，所以目前不需要shard_id。
*/
struct free_xattr {
    constexpr static char *xattr_names[] = {"type"};
    constexpr static size_t xattr_count = SPDK_COUNTOF(xattr_names);
    constexpr static blob_type type = blob_type::free;

    static void get_xattr_value(void *arg, const char *name, const void **value, size_t *value_len) {
        auto* ctx = static_cast<free_xattr*>(arg);

        if(!strcmp("type", name))  {
            *value = &(ctx->type);
            *value_len = sizeof(ctx->type);
            return;
        }
        *value = NULL;
        *value_len = 0;
    }

    void blob_set_xattr(struct spdk_blob *blob) {
        spdk_blob_set_xattr(blob, "type", &type, sizeof(type));
    }
};
#pragma GCC diagnostic pop
