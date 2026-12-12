// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "pg/immutable/pg.h"
#include "localstore/core/blob_manager.h"
#include "runtime/core_sharded.h"
#include <spdk/bdev.h>
#include <spdk/event.h>
#include <cstdio>
#include <cstdlib>

extern "C" {
struct vbdev_error_inject_opts {
    uint32_t io_type;
    uint32_t error_type;
    uint32_t error_num;
    uint64_t error_qd;
    uint64_t corrupt_offset;
    uint8_t corrupt_value;
};
int vbdev_error_inject_error(char*, const vbdev_error_inject_opts*);
}

namespace {
void check(bool condition, const char* message, int rc = 0) {
    if (condition) return;
    std::fprintf(stderr, "Immutable durability test failed: %s (%d)\n", message, rc);
    std::abort();
}

struct fixture {
    std::string bdev = "EE_LogTest";
    std::shared_ptr<immutable::pg> pg;
    osd::immutable_replica_request put;
    osd::read_request read;
    osd::read_reply reply;
    size_t stage{};

    void inject(spdk_bdev_io_type operation, uint32_t type) {
        const vbdev_error_inject_opts opts{.io_type = operation, .error_type = type,
            .error_num = 1, .corrupt_value = 1};
        check(vbdev_error_inject_error(bdev.data(), &opts) == 0, "arm SPDK error bdev");
    }

    void next(int rc) {
        constexpr uint32_t fail = 1, corrupt_data = 3;
        switch (stage++) {
        case 0:
            check(!rc, "seed committed object", rc);
            inject(SPDK_BDEV_IO_TYPE_READ, corrupt_data);
            inject(SPDK_BDEV_IO_TYPE_WRITE, fail);
            break;
        case 1:
            check(rc == -EIO, "repair payload write must report error", rc);
            inject(SPDK_BDEV_IO_TYPE_FLUSH, fail);
            break;
        case 2:
            check(rc == -EIO, "matching checksum must not bypass failed write or flush", rc);
            inject(SPDK_BDEV_IO_TYPE_READ, corrupt_data);
            inject(SPDK_BDEV_IO_TYPE_FLUSH, fail);
            break;
        case 3:
            check(rc == -EIO, "repair payload flush must report error", rc);
            inject(SPDK_BDEV_IO_TYPE_FLUSH, fail);
            break;
        case 4:
            check(rc == -EIO, "matching checksum must not bypass failed repair flush", rc);
            break;
        case 5:
            check(!rc, "replayed repair reaches durable ACK", rc);
            read.set_object_name(put.object_name());
            read.set_immutable_epoch(1);
            read.set_length(put.data().size());
            pg->read(&read, &reply, google::protobuf::NewCallback(this, &fixture::verify), nullptr);
            return;
        default:
            std::abort();
        }
        pg->replica(put, [this](int rc) { next(rc); });
    }

    void verify() {
        check(!reply.state() && reply.data() == put.data(), "read back repaired data", reply.state());
        pg->stop([this](int rc) {
            check(!rc, "stop replica", rc);
            pg.reset();
            blobstore_fini([](void*, int rc) {
                check(!rc, "close blobstore", rc);
                core_sharded::stop_all();
                spdk_app_stop(0);
            }, nullptr);
        });
    }
};

void start_fault_test(void* arg) {
    auto& test = *static_cast<fixture*>(arg);
    core_sharded::construct(core_sharded::system::begin(), core_sharded::system::capacity(), "immutable-test");
    blobstore_init(test.bdev, "immutable-repair-test", true, [&test](void*, int rc) {
        check(!rc, "initialize blobstore", rc);
        core_sharded::get_core_sharded().invoke_on(0, [&test] {
            using pool_type = runtime::memory::dma_buffer_pool;
            auto pool = std::make_shared<pool_type>(pool_type::config{
                .block_size = object_store::blob_size, .block_count = 2, .name = "immutable-test"});
            check(pool->init(), "initialize DMA pool");
            immutable::create(1, 0, 1, 0, {{.node_id = 1}, {.node_id = 2}, {.node_id = 3}}, std::move(pool),
                [&test](int rc, std::shared_ptr<immutable::pg> pg) {
                    check(!rc, "create replica", rc);
                    test.pg = std::move(pg);
                    test.put.set_object_name("repair");
                    test.put.set_epoch(1);
                    test.put.set_target_osd(1);
                    test.put.set_operation(osd::immutable_replica_request::PUT);
                    test.put.set_data(std::string(object_store::unit_size, 'a'));
                    test.put.set_sha256(immutable::pg::digest(test.put.data()));
                    test.pg->replica(test.put, [&test](int rc) { test.next(rc); });
                });
        });
    }, nullptr);
}
}

int main(int argc, char** argv) {
    osd::immutable_config config;
    config.set_epoch(1);
    config.add_members(1);
    config.add_members(2);
    config.add_members(3);
    if (immutable::valid_config(config, 1)) return 1;
    config.set_format(immutable::disk_format);
    if (!immutable::valid_config(config, 1) || immutable::valid_config(config, 4)) return 1;
    config.set_members(2, 1);
    if (immutable::valid_config(config, 1)) return 1;
    const auto empty = immutable::pg::digest("");
    const unsigned char expected[] = {
        0xe3,0xb0,0xc4,0x42,0x98,0xfc,0x1c,0x14,0x9a,0xfb,0xf4,0xc8,0x99,0x6f,0xb9,0x24,
        0x27,0xae,0x41,0xe4,0x64,0x9b,0x93,0x4c,0xa4,0x95,0x99,0x1b,0x78,0x52,0xb8,0x55};
    if (empty != std::string(reinterpret_cast<const char*>(expected), sizeof(expected)) ||
        immutable::pg::digest("A") == immutable::pg::digest("B") ||
        immutable::pg::digest(std::string("a\0b", 3)) == immutable::pg::digest("a")) {
        std::fputs("immutable SHA-256 contract failed\n", stderr);
        return 1;
    }
    if (argc == 1) return 0;
    spdk_app_opts opts{};
    spdk_app_opts_init(&opts, sizeof(opts));
    opts.name = "immutable_repair_test";
    const int parsed = spdk_app_parse_args(argc, argv, &opts, nullptr, nullptr, nullptr, nullptr);
    if (parsed != SPDK_APP_PARSE_ARGS_SUCCESS) return parsed;
    spdk_iobuf_opts iobuf{};
    iobuf.opts_size = sizeof(iobuf);
    spdk_iobuf_get_opts(&iobuf, sizeof(iobuf));
    iobuf.small_pool_count = 2048;
    iobuf.large_pool_count = 256;
    if (int rc = spdk_iobuf_set_opts(&iobuf)) return rc;
    fixture test;
    const auto rc = spdk_app_start(&opts, start_fault_test, &test);
    spdk_app_fini();
    return rc;
}
