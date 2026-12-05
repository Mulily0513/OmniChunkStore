// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "localstore/objectstore/blob_recovery.h"

namespace localstore {
namespace {
template<class Attributes, class Restore>
blob_scan_handler object_handler(std::vector<object_blob_index>& indexes, Restore restore) {
    return {true, [&indexes, restore](uint32_t shard, spdk_blob* blob) {
        auto attrs = Attributes::parse_xattr(blob);
        if (!attrs || attrs->shard_id != shard) {
            SPDK_ERRLOG("invalid object metadata for blob %lu in shard %u\n",
                        spdk_blob_get_id(blob), shard);
            return -EINVAL;
        }
        auto& object = indexes[shard][attrs->pg][attrs->obj_name];
        restore(object, *attrs, omnistore_blob{blob, spdk_blob_get_id(blob)});
        return 0;
    }};
}
}

void register_object_blob_recovery(blob_scan_handlers& handlers,
                                   std::vector<object_blob_index>& indexes) {
    handlers.emplace(blob_type::object, object_handler<object_xattr>(indexes,
        [](auto& object, const auto& attrs, omnistore_blob blob) {
            object.origin = blob;
            object.logical_size = attrs.logical_size;
        }));
    handlers.emplace(blob_type::object_snap, object_handler<object_snap_xattr>(indexes,
        [](auto& object, auto& attrs, omnistore_blob blob) {
            object_store::snap snapshot;
            snapshot.snap_blob = blob;
            snapshot.snap_name = std::move(attrs.snap_name);
            object.snap_list.push_back(std::move(snapshot));
        }));
    handlers.emplace(blob_type::object_recover, object_handler<object_recover_xattr>(indexes,
        [](auto& object, const auto&, omnistore_blob blob) {
            object.recover = blob;
        }));
}

void take_recovered_objects(uint32_t shard, const object_store::container& objects) {
    for (const auto& [name, object] : objects) {
        take_recovered_blob(shard, object.origin.blob);
        take_recovered_blob(shard, object.recover.blob);
        for (const auto& snapshot : object.snap_list) {
            take_recovered_blob(shard, snapshot.snap_blob.blob);
        }
    }
}
}
