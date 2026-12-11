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

#include "pg/blob_types.h"
#include "disk_log.h"


SPDK_LOG_REGISTER_COMPONENT(disk_log)

static void create_disk_log(spdk_blob_store* bs, spdk_io_channel* channel, std::string pg,
                            make_disklog_complete done, void* arg, uint32_t shard_id, blob_type type) {
    auto attrs = std::make_shared<log_xattr>(
        log_xattr{.shard_id = shard_id, .pg = std::move(pg), .type = type});
    spdk_blob_xattr_opts opts{};
    opts.names = (char**)log_xattr::xattr_names;
    opts.count = log_xattr::xattr_count;
    opts.ctx = attrs.get();
    opts.get_value = log_xattr::get_xattr_value;
    localstore::log_store::create(bs, channel, 1_GB, opts,
        [attrs, done = std::move(done), arg](std::unique_ptr<localstore::log_store> log, int rc) {
            if (rc) { done(arg, nullptr, rc); return; }
            auto* result = new disk_log(std::move(log));
            done(arg, result, 0);
        });
}

void make_disk_log(spdk_blob_store* bs, spdk_io_channel* channel, std::string pg,
                   make_disklog_complete done, void* arg, uint32_t shard_id) {
    create_disk_log(bs, channel, std::move(pg), std::move(done), arg, shard_id, blob_type::log);
}

void make_immutable_decision_log(spdk_blob_store* bs, spdk_io_channel* channel, std::string pg,
                                 make_disklog_complete done, void* arg, uint32_t shard_id) {
    create_disk_log(bs, channel, std::move(pg), std::move(done), arg, shard_id, blob_type::immutable_decision_log);
}

disk_log* make_disk_log(spdk_blob_store* bs, spdk_io_channel* channel, spdk_blob* blob) {
    return new disk_log(localstore::log_store::adopt(bs, channel, blob));
}
