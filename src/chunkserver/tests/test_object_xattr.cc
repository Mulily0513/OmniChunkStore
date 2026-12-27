// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "localstore/objectstore/object_types.h"
#include <cstdio>
#include <vector>

// Exercise only the xattr binding contract, without starting a device or
// replacing the real SPDK implementation in any production/test executable.
struct spdk_blob {
    std::map<std::string, std::string> attrs;
};
static int fail_call = -1;
static int calls = 0;
static int remove_error = 0;
static std::vector<std::string> order;

extern "C" int spdk_blob_set_xattr(spdk_blob* blob, const char* name,
                                  const void* value, uint16_t length) {
    order.emplace_back(name);
    if (calls++ == fail_call) return -ENOMEM;
    blob->attrs[name] = std::string(static_cast<const char*>(value), length);
    return 0;
}

extern "C" int spdk_blob_get_xattr_value(spdk_blob* blob, const char* name,
                                        const void** value, size_t* length) {
    const auto attr = blob->attrs.find(name);
    if (attr == blob->attrs.end()) return -ENOENT;
    *value = attr->second.data();
    *length = attr->second.size();
    return 0;
}

extern "C" int spdk_blob_remove_xattr(spdk_blob* blob, const char* name) {
    if (remove_error != 0) return remove_error;
    return blob->attrs.erase(name) == 0 ? -ENOENT : 0;
}

template<class T> static std::string encoded(const T& value) {
    return std::string(reinterpret_cast<const char*>(&value), sizeof(value));
}

int main() {
    object_xattr attrs{.shard_id = 2, .pg = "1.7",
                       .obj_name = std::string("key\0end", 7), .logical_size = 129};
    for (int failure = 0; failure < 5; ++failure) {
        spdk_blob blob;
        blob.attrs["type"] = encoded(blob_type::free);
        fail_call = failure;
        calls = 0;
        order.clear();
        if (attrs.blob_set_xattr(&blob) != -ENOMEM || calls != failure + 1 ||
            blob.attrs["type"] != encoded(blob_type::free)) {
            std::fprintf(stderr, "xattr failure %d was hidden or changed type early\n", failure);
            return 1;
        }
        // A failed pooled allocation remains reusable; all partial values must
        // be overwritten before it can become an object on the next attempt.
        fail_call = -1;
        calls = 0;
        order.clear();
        if (attrs.blob_set_xattr(&blob) != 0 || calls != 5 || order.back() != "type" ||
            blob.attrs["type"] != encoded(blob_type::object) ||
            blob.attrs["shard"] != encoded(attrs.shard_id) ||
            blob.attrs["pg"] != attrs.pg || blob.attrs["name"] != attrs.obj_name ||
            blob.attrs["size"] != encoded(attrs.logical_size)) {
            std::fputs("complete xattr binding/retry contract failed\n", stderr);
            return 1;
        }
    }
    spdk_blob reused;
    reused.attrs["type"] = encoded(blob_type::free);
    reused.attrs["staging_id"] = "previous-attempt";
    remove_error = -EIO;
    if (attrs.blob_set_xattr(&reused) != -EIO ||
        reused.attrs["type"] != encoded(blob_type::free) ||
        reused.attrs["staging_id"] != "previous-attempt") {
        std::fputs("staging identity removal failure published the blob\n", stderr);
        return 1;
    }
    remove_error = 0;
    if (attrs.blob_set_xattr(&reused) != 0 || reused.attrs.contains("staging_id") ||
        reused.attrs["type"] != encoded(blob_type::object)) {
        std::fputs("reused blob retained its previous staging identity\n", stderr);
        return 1;
    }
    attrs.staging_id = "current-attempt";
    if (attrs.blob_set_xattr(&reused) != 0 || reused.attrs["staging_id"] != attrs.staging_id) {
        std::fputs("current staging identity was not bound\n", stderr);
        return 1;
    }
    attrs.staging_id.clear();
    spdk_blob old_blob;
    attrs.blob_set_xattr(&old_blob);
    old_blob.attrs.erase("size");
    auto recovered = object_xattr::parse_xattr(&old_blob);
    if (!recovered || recovered->logical_size != 0 || recovered->obj_name != attrs.obj_name) {
        std::fputs("legacy object metadata without size failed to load\n", stderr);
        return 1;
    }
    old_blob.attrs["shard"] = "x";
    if (object_xattr::parse_xattr(&old_blob)) {
        std::fputs("malformed shard metadata was accepted\n", stderr);
        return 1;
    }
    std::puts("object xattr binding/error propagation passed");
    return 0;
}
