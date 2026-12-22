// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "pg/immutable/pg.h"
#include "localstore/core/blob_manager.h"
#include "runtime/core_sharded.h"
#include <spdk/bdev.h>
#include <spdk/event.h>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <utility>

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

std::string encode(std::string_view data) {
    std::string entries;
    while (!data.empty()) {
        const auto bytes = std::min<size_t>(data.size(), immutable::checksum::block_size);
        auto crc = immutable::checksum::crc32c(data.substr(0, bytes));
        for (uint32_t index = 0; index < immutable::checksum::entry_size; ++index) {
            entries.push_back(static_cast<char>(crc & 0xff));
            crc >>= 8;
        }
        data.remove_prefix(bytes);
    }
    return entries;
}

void checksum_tests() {
    using namespace immutable::checksum;
    check(crc32c("123456789") == 0xe3069283 && crc32c("") == 0, "Castagnoli test vectors");
    auto two_blocks = std::string(block_size, '\0') + "123456789";
    check(verify(two_blocks, "\xad\xba\x43\xbc\x83\x92\x06\xe3"), "Go wire vector");
    check(!verify(two_blocks, "\xac\xba\x43\xbc\x83\x92\x06\xe3"), "corrupt CRC array");
    two_blocks.back() ^= 1;
    check(!verify(two_blocks, "\xad\xba\x43\xbc\x83\x92\x06\xe3"), "bad checksum");
    for (const auto size : {0U, 1U, 4096U, block_size - 1, block_size, block_size + 1,
                           1U << 20, max_size - 1, max_size}) {
        const std::string buffer(size, 'b');
        const auto entries = encode(buffer);
        check(verify(buffer, entries) && !verify(buffer, entries + '?'), "checksum count");
    }
    check(!verify(std::string(max_size + 1, 'b'), {}), "oversized checksum input");
    check(cover(max_size, 4096, 4096).bytes == block_size, "4 KiB read covers 32 KiB");
    check(cover(max_size, 28 * 1024, 8192).bytes == 2 * block_size, "cross-block read");
    check(cover(max_size, UINT64_MAX, UINT64_MAX).bytes == 0, "out-of-range overflow");
    check(cover(max_size, max_size - 1, UINT64_MAX).length == 1, "length clips before addition");

    osd::immutable_record value, decoded;
    value.set_state(osd::immutable_record::LIVE);
    value.set_epoch(UINT64_MAX);
    value.set_size(max_size);
    value.set_format(format);
    value.set_content_sha256(std::string(32, 's'));
    value.set_crc32c_le(std::string(encoded_size(max_size), 'c'));
    const auto encoded = value.SerializeAsString();
    check(encoded.size() == 569 && !immutable::decode_record(encoded, UINT64_MAX, &decoded), "max record xattr");
    check(immutable::decode_record(encoded, 1, &decoded) == -EILSEQ, "wrong record epoch");
    check(immutable::decode_record(std::string_view(encoded).substr(0, encoded.size() - 1), UINT64_MAX, &decoded) == -EILSEQ,
          "truncated record");
    value.set_format(format + 1);
    check(immutable::decode_record(value.SerializeAsString(), UINT64_MAX, &decoded) == -EILSEQ, "unknown record version");
    value.set_format(format);
    value.set_size(max_size + 1);
    check(immutable::decode_record(value.SerializeAsString(), UINT64_MAX, &decoded) == -EILSEQ, "oversized record length");
    value.set_size(block_size);
    check(immutable::decode_record(value.SerializeAsString(), UINT64_MAX, &decoded) == -EILSEQ, "bad record checksum count");
}

struct fixture {
    std::string bdev = "EE_LogTest";
    std::shared_ptr<immutable::pg> pg;
    osd::immutable_replica_request put;
    osd::read_request read;
    osd::read_reply reply;
    size_t stage{};
    size_t range_index{};
    size_t counted_read{};
    std::vector<std::pair<uint64_t, uint64_t>> ranges;
    spdk_bdev_io_stat before{}, after{};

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
        put.set_object_name(std::string(immutable::max_object_name_size, 'n'));
        auto* data = put.mutable_data();
        data->resize(immutable::checksum::max_size - 3);
        std::mt19937 random(12345);
        for (auto& byte : *data) byte = static_cast<char>(random());
        put.set_sha256(immutable::pg::digest(*data));
        put.set_crc32c_le(encode(*data));
        pg->replica(put, [this](int rc) {
            check(!rc, "write max-name object with full checksum array", rc);
            spdk_bdev_get_device_stat(spdk_bdev_get_by_name(bdev.c_str()), &before,
                [](spdk_bdev*, spdk_bdev_io_stat*, void* arg, int rc) {
                    check(!rc, "snapshot bdev read counters", rc);
                    auto* test = static_cast<fixture*>(arg);
                    test->read_range(4096, 4096, &fixture::check_read_bytes);
                }, this);
        });
    }

    void read_range(uint64_t offset, uint64_t length, void (fixture::*callback)()) {
        read.set_object_name(put.object_name());
        read.set_offset(offset);
        read.set_length(length);
        reply.Clear();
        pg->read(&read, &reply, google::protobuf::NewCallback(this, callback), nullptr);
    }

    void check_read_bytes() {
        const auto offset = read.offset();
        check(!reply.state() && reply.data() == std::string_view(put.data()).substr(offset, read.length()),
              "counted range content", reply.state());
        spdk_bdev_get_device_stat(spdk_bdev_get_by_name(bdev.c_str()), &after,
            [](spdk_bdev*, spdk_bdev_io_stat*, void* arg, int rc) {
                check(!rc, "read bdev counters", rc);
                auto* test = static_cast<fixture*>(arg);
                const auto bytes = test->after.bytes_read - test->before.bytes_read;
                const auto ops = test->after.num_read_ops - test->before.num_read_ops;
                std::printf("Immutable range: request=%llu backend=%llu ops=%llu\n",
                    static_cast<unsigned long long>(test->read.length()), static_cast<unsigned long long>(bytes),
                    static_cast<unsigned long long>(ops));
                if (test->counted_read == 2) {
                    check(bytes == immutable::checksum::max_size && ops == 4, "full read submits four cluster I/Os");
                    return test->check_ranges();
                }
                check(bytes == immutable::checksum::block_size && ops == 1, "small read submits one 32 KiB I/O");
                test->before = test->after;
                const auto next_size = ++test->counted_read == 1 ? immutable::checksum::block_size : immutable::checksum::max_size;
                test->read_range(0, next_size, &fixture::check_read_bytes);
            }, this);
    }

    void check_ranges() {
        const auto size = put.data().size();
        ranges = {{0, size}, {size - 7, UINT64_MAX}, {size, 1}, {UINT64_MAX, 2}, {1, 0}};
        for (uint32_t offset = immutable::checksum::block_size; offset < size; offset += immutable::checksum::block_size)
            ranges.emplace_back(offset - 3, 37);
        std::mt19937 random(54321);
        for (size_t index = 0; index < 64; ++index)
            ranges.emplace_back(random() % size, random() % (2 * immutable::checksum::block_size));
        read_range(ranges.front().first, ranges.front().second, &fixture::check_range);
    }

    void check_range() {
        const auto [offset, length] = ranges[range_index++];
        const std::string_view data(put.data());
        const auto expected = offset >= data.size() ? std::string_view{} : data.substr(offset, length);
        check(!reply.state() && reply.data() == expected, "range matches original slice", reply.state());
        if (range_index < ranges.size()) {
            const auto [next_offset, next_length] = ranges[range_index];
            return read_range(next_offset, next_length, &fixture::check_range);
        }
        inject(SPDK_BDEV_IO_TYPE_READ, 3);
        read_range(4096, 4096, &fixture::check_corruption);
    }

    void check_corruption() {
        check(reply.state() == -EILSEQ && reply.data().empty(), "corruption outside requested slice fails closed", reply.state());
        inject(SPDK_BDEV_IO_TYPE_READ, 1);
        read_range((1U << 20) - 4, 8, &fixture::check_partial_io_failure);
    }

    void check_partial_io_failure() {
        check(reply.state() == -EIO && reply.data().empty(), "failed multi-cluster read returns no data", reply.state());
        auto deletion = put;
        deletion.set_operation(osd::immutable_replica_request::DELETE);
        deletion.clear_data();
        deletion.clear_sha256();
        deletion.clear_checksum_format();
        deletion.clear_crc32c_le();
        pg->replica(deletion, [this](int rc) {
            check(!rc, "delete range object", rc);
            uint32_t size{};
            check(pg->stat(put.object_name(), put.epoch(), &size) == -ENOENT, "deleted object is absent");
            pg->replica(put, [this](int rc) {
                check(rc == -ESTALE, "historical PUT cannot resurrect tombstone", rc);
                check_failed_publication();
            });
        });
    }

    void check_failed_publication() {
        put.set_object_name("first-barrier");
        put.set_data("partial write");
        put.set_sha256(immutable::pg::digest(put.data()));
        put.set_crc32c_le(encode(put.data()));
        inject(SPDK_BDEV_IO_TYPE_FLUSH, 1);
        pg->replica(put, [this](int rc) {
            check(rc == -EIO, "new PUT must fail first durability barrier", rc);
            uint32_t size{};
            check(pg->stat(put.object_name(), put.epoch(), &size) == -ENOENT, "first barrier failure cannot publish LIVE");
            pg->replica(put, [this](int rc) {
                check(!rc, "replay after the first barrier failure", rc);
                check_legacy_put();
            });
        });
    }

    void check_legacy_put() {
        put.set_object_name("legacy");
        put.set_data("a");
        put.set_sha256(immutable::pg::digest(put.data()));
        put.clear_checksum_format();
        put.clear_crc32c_le();
        pg->replica(put, [this](int rc) {
            check(!rc, "legacy SDK writes a legacy record", rc);
            put.set_checksum_format(immutable::checksum::format);
            put.set_crc32c_le(encode(put.data()));
            pg->replica(put, [this](int rc) {
                check(!rc, "new request can replay legacy record", rc);
                read_range(0, UINT64_MAX, &fixture::check_legacy_read);
            });
        });
    }

    void check_legacy_read() {
        check(!reply.state() && reply.data() == put.data(), "read legacy object", reply.state());
        stop();
    }

    void stop() {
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
                .block_size = object_store::blob_size, .block_count = 2, .name = "immutable-test", .range_reads = true});
            check(pool->init(), "initialize DMA pool");
            check(pool->allocate_range(32768).capacity() == 32768, "small read does not lease a full-sized slot");
            std::vector<immutable::dma_buffer> leases;
            for (size_t index = 0; index < 64; ++index) leases.push_back(pool->allocate_range(32768));
            check(leases.back() && !pool->allocate_range(32768) && pool->available_blocks() == 2,
                  "small tier exhaustion does not take a large DMA slot");
            leases.clear();
            for (size_t index = 0; index < 4; ++index) leases.push_back(pool->allocate_range(1U << 20));
            check(leases[0].capacity() == (1U << 20) && leases[2].capacity() == (2U << 20) &&
                  leases[3].capacity() == object_store::blob_size, "large-range burst borrows larger slots");
            leases.clear();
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
                    test.put.set_checksum_format(immutable::checksum::format);
                    test.put.set_crc32c_le(encode(test.put.data()));
                    test.pg->replica(test.put, [&test](int rc) { test.next(rc); });
                });
        });
    }, nullptr);
}
}

int main(int argc, char** argv) {
    checksum_tests();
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
