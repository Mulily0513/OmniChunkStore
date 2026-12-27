// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "pg/immutable/pg.h"
#include "pg/immutable/erasure.h"
#include "pg/immutable/migration.h"
#include "pg/immutable/transfer.h"
#include "localstore/core/blob_manager.h"
#include "localstore/objectstore/blob_recovery.h"
#include "pg/blob_types.h"
#include "runtime/core_sharded.h"
#include "runtime/observability/io_metrics.h"
#include "transport/rpc/rpc_controller.h"
#include <spdk/bdev.h>
#include <spdk/event.h>
#include <prometheus/registry.h>
#include <array>
#include <bit>
#include <cstdio>
#include <cstdlib>
#include <endian.h>
#include <functional>
#include <memory>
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
void __real_spdk_blob_sync_md(spdk_blob*, spdk_blob_op_complete, void*);
void __real_spdk_blob_io_write(spdk_blob*, spdk_io_channel*, void*, uint64_t, uint64_t, spdk_blob_op_complete, void*);
void __real_spdk_blob_io_read(spdk_blob*, spdk_io_channel*, void*, uint64_t, uint64_t, spdk_blob_op_complete, void*);
}

namespace {
void check(bool condition, const char* message, int rc = 0) {
    if (condition) return;
    std::fprintf(stderr, "Immutable durability test failed: %s (%d)\n", message, rc);
    std::abort();
}

enum class metadata_fault { none, sync, flush };
metadata_fault live_metadata_fault = metadata_fault::none;
metadata_fault seal_metadata_fault = metadata_fault::none;
metadata_fault staging_metadata_fault = metadata_fault::none;
metadata_fault migration_proof_fault = metadata_fault::none;
metadata_fault retirement_metadata_fault = metadata_fault::none;
char* metadata_flush_bdev = nullptr;
char* expected_dma_write = nullptr;
size_t expected_dma_write_bytes = 0;
bool capture_dma_read{};
bool corrupt_next_payload_read{};
const char* observed_dma_read{};

struct metadata_sync_context {
    spdk_blob_op_complete complete;
    void* arg;
};
}

extern "C" void __wrap_spdk_blob_io_read(spdk_blob* blob, spdk_io_channel* channel, void* data,
                                         uint64_t offset, uint64_t blocks, spdk_blob_op_complete done, void* arg) {
    if (std::exchange(capture_dma_read, false)) observed_dma_read = static_cast<const char*>(data);
    if (std::exchange(corrupt_next_payload_read, false)) {
        struct read_fault { char* data; spdk_blob_op_complete done; void* arg; };
        return __real_spdk_blob_io_read(blob, channel, data, offset, blocks, [](void* opaque, int rc) {
            const std::unique_ptr<read_fault> fault(static_cast<read_fault*>(opaque));
            if (!rc) fault->data[0] ^= 1;
            fault->done(fault->arg, rc);
        }, new read_fault{static_cast<char*>(data), done, arg});
    }
    __real_spdk_blob_io_read(blob, channel, data, offset, blocks, done, arg);
}

extern "C" void __wrap_spdk_blob_io_write(spdk_blob* blob, spdk_io_channel* channel, void* data,
                                          uint64_t offset, uint64_t blocks, spdk_blob_op_complete done, void* arg) {
    if (expected_dma_write && blocks * object_store::unit_size == immutable::checksum::max_size) {
        check(data == expected_dma_write && offset == 0, "SPDK receives the exact input DMA address");
        const auto* bytes = static_cast<const char*>(data);
        for (size_t index = expected_dma_write_bytes; index < immutable::checksum::max_size; ++index)
            check(bytes[index] == 0, "physical padding must be zero without overwriting the logical size");
        expected_dma_write = nullptr;
    }
    __real_spdk_blob_io_write(blob, channel, data, offset, blocks, done, arg);
}

extern "C" void __wrap_spdk_blob_sync_md(spdk_blob* blob, spdk_blob_op_complete complete, void* arg) {
    const void* value = nullptr;
    size_t size = 0;
    auto* fault = &live_metadata_fault;
    auto* key = "immutable_record";
    if (retirement_metadata_fault != metadata_fault::none &&
        spdk_blob_get_xattr_value(blob, "immutable_migration_retired_v1", &value, &size) == 0) {
        fault = &retirement_metadata_fault;
        key = "immutable_migration_retired_v1";
    } else if (migration_proof_fault != metadata_fault::none &&
        spdk_blob_get_xattr_value(blob, "immutable_migration_complete_v1", &value, &size) == 0) {
        fault = &migration_proof_fault;
        key = "immutable_migration_complete_v1";
    } else if (seal_metadata_fault != metadata_fault::none &&
        spdk_blob_get_xattr_value(blob, "immutable_config", &value, &size) == 0) {
        fault = &seal_metadata_fault;
        key = "immutable_config";
    } else if (staging_metadata_fault != metadata_fault::none &&
               spdk_blob_get_xattr_value(blob, "immutable_migration_v1", &value, &size) == 0) {
        fault = &staging_metadata_fault;
        key = "immutable_migration_v1";
    }
    if (*fault == metadata_fault::none || spdk_blob_get_xattr_value(blob, key, &value, &size) != 0) {
        return __real_spdk_blob_sync_md(blob, complete, arg);
    }
    if (std::exchange(*fault, metadata_fault::none) == metadata_fault::sync) {
        return complete(arg, -EIO);
    }
    __real_spdk_blob_sync_md(blob, [](void* opaque, int rc) {
        const std::unique_ptr<metadata_sync_context> context(static_cast<metadata_sync_context*>(opaque));
        check(!rc, "metadata sync must succeed before injecting its Flush failure", rc);
        const vbdev_error_inject_opts opts{.io_type = SPDK_BDEV_IO_TYPE_FLUSH, .error_type = 1, .error_num = 1};
        check(vbdev_error_inject_error(metadata_flush_bdev, &opts) == 0, "arm the metadata Flush failure");
        context->complete(context->arg, rc);
    }, new metadata_sync_context{complete, arg});
}

namespace {
struct migration_channel : google::protobuf::RpcChannel {
    explicit migration_channel(std::shared_ptr<immutable::pg> receiver, bool interrupt)
      : receiver(std::move(receiver)), interrupt(interrupt) {}

    void CallMethod(const google::protobuf::MethodDescriptor* method, google::protobuf::RpcController* controller,
                    const google::protobuf::Message* request, google::protobuf::Message* reply,
                    google::protobuf::Closure* done) override {
        const auto* input = dynamic_cast<const osd::migration_read_request*>(request);
        auto* output = dynamic_cast<osd::migration_read_reply*>(reply);
        check(input && output && method->name() == "process_migration_read", "migration uses internal RPC");
        check(input->pool_id() == 1 && input->pg_id() == 13 && input->source_epoch() == 1 &&
              input->target_epoch() == 2 && input->source_osd() == 1 && input->target_osd() == 1,
              "migration preserves route identity");
        const bool lose_reply = interrupt && input->operation() == osd::migration_read_request::KEYS;
        receiver->migration_read(*input, *output, [output, controller, lose_reply, done](int rc) {
            output->set_state(rc);
            if (lose_reply) {
                check(!rc, "lose a reply after the source cursor already advanced", rc);
                controller->SetFailed("fixture lost the response");
            }
            done->Run();
        });
    }

    std::shared_ptr<immutable::pg> receiver;
    bool interrupt;
};

struct repair_channel : google::protobuf::RpcChannel {
    explicit repair_channel(std::shared_ptr<immutable::pg> receiver, uint64_t group = 3, int node = 2)
      : receiver(std::move(receiver)), group(group), node(node) {}

    void CallMethod(const google::protobuf::MethodDescriptor* method, google::protobuf::RpcController* controller,
                    const google::protobuf::Message* request, google::protobuf::Message* reply,
                    google::protobuf::Closure* done) override {
        using operation = osd::native_chunk_request;
        const auto* input = dynamic_cast<const operation*>(request);
        auto* output = dynamic_cast<osd::native_chunk_reply*>(reply);
        check(input && output && method->name() == "process_native_chunk", "repair uses native RPC");
        check(input->pool_id() == 1 && input->pg_id() == group && input->target_osd() == node && input->epoch() == 1,
              "repair preserves placement identity");
        if (input->operation() == operation::STAT || input->operation() == operation::VERIFY_FRAGMENT) ++probes;
        else if (input->operation() == operation::REPAIR) ++writes;
        else if (input->operation() == operation::READ) ++reads;
        else std::abort();
        auto started = input->operation() == operation::REPAIR ? std::exchange(on_repair_started, {}) : nullptr;
        receiver->native(input, output, done, controller);
        if (started) started(*receiver);
    }

    std::shared_ptr<immutable::pg> receiver;
    uint64_t group;
    int node;
    unsigned probes{};
    unsigned writes{};
    unsigned reads{};
    std::function<void(immutable::pg&)> on_repair_started;
};

constexpr std::string_view sample_identity = "\x03\x90\x58\xc6\xf2\xc0\xcb\x49\x2c\x53\x3b\x0a\x4d\x14\xef\x77"
                                             "\xcc\x0f\x78\xab\xcc\xce\xd5\x28\x7d\x84\xa1\xa2\x01\x1c\xfb\x81";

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
    value.set_chunk_id(UINT64_MAX);
    value.set_format(immutable::native_record_format);
    value.set_crc32c_le(std::string(encoded_size(max_size), 'c'));
    auto native = [](const osd::immutable_record& record) {
        auto bytes = record.SerializeAsString();
        const auto checksum = htole32(crc32c(bytes));
        bytes.append(reinterpret_cast<const char*>(&checksum), sizeof(checksum));
        return bytes;
    };
    auto raw = native(value);
    check(!immutable::decode_native_record(raw, UINT64_MAX, UINT64_MAX, &decoded), "decode V3 record");
    check(immutable::decode_native_record(raw, UINT64_MAX, 1, &decoded) == -EILSEQ, "wrong native identity");
    check(immutable::decode_native_record(raw, 1, UINT64_MAX, &decoded) == -EILSEQ, "wrong record epoch");
    check(immutable::decode_native_record(std::string_view(raw).substr(0, raw.size() - 1), UINT64_MAX, UINT64_MAX, &decoded) == -EILSEQ,
          "truncated record");
    for (const auto legacy_format : {0U, 2U}) {
        value.set_format(legacy_format);
        check(immutable::decode_native_record(native(value), UINT64_MAX, UINT64_MAX, &decoded) == -EILSEQ,
              "legacy record rejected even with a valid metadata CRC");
    }
    raw.back() ^= 1;
    check(immutable::decode_native_record(raw, UINT64_MAX, UINT64_MAX, &decoded) == -EILSEQ, "native metadata CRC");
    value.set_format(4);
    check(immutable::decode_native_record(native(value), UINT64_MAX, UINT64_MAX, &decoded) == -EILSEQ, "unknown native format");
    value.set_format(immutable::native_record_format);
    value.set_size(block_size);
    check(immutable::decode_native_record(native(value), UINT64_MAX, UINT64_MAX, &decoded) == -EILSEQ, "malformed native CRC array");
}

void erasure_reconstruction_tests() {
    const std::array<uint32_t, 3> layouts{2, 4, 8};
    const std::array<std::string_view, 3> parity_vectors{"\x8f\x01", "\x3d\x29\x7d\xe9", "\x83\x6c\xd1\x9e"};
    for (size_t layout = 0; layout < layouts.size(); ++layout) {
        const auto data = layouts[layout];
        const auto parity = parity_vectors[layout].size() / 2;
        const auto total = data + parity;
        std::array<std::array<char, 2>, immutable::erasure::max_slots> fragments{};
        for (uint32_t slot = 0; slot < data; ++slot)
            fragments[slot] = {char(2 * slot + 1), slot + 1 == data ? char(0) : char(2 * slot + 2)};
        for (uint32_t slot = 0; slot < parity; ++slot)
            std::copy_n(parity_vectors[layout].data() + 2 * slot, 2, fragments[data + slot].begin());
        for (uint32_t mask = 1; mask < (1U << total); ++mask) {
            if (static_cast<size_t>(std::popcount(mask)) > parity) continue;
            std::array<uint32_t, 8> slots{};
            std::array<std::string_view, 8> source{};
            uint32_t used = 0;
            for (uint32_t slot = 0; slot < total && used < data; ++slot) {
                if (mask & (1U << slot)) continue;
                slots[used] = slot;
                source[used++] = {fragments[slot].data(), fragments[slot].size()};
            }
            for (uint32_t missing = 0; missing < total; ++missing) {
                if (!(mask & (1U << missing))) continue;
                std::array<char, 2> reconstructed{};
                auto rc = immutable::erasure::reconstruct(data, parity, std::span(slots).first(data),
                    std::span(source).first(data), missing, reconstructed);
                check(!rc && reconstructed == fragments[missing], "ISA-L reconstructs the Go v1 data and parity vectors", rc);
            }
        }
    }
    std::array<char, 2> output{};
    const std::array<uint32_t, 2> duplicate{0, 0};
    const std::array<std::string_view, 2> bytes{"ab", "cd"};
    check(immutable::erasure::reconstruct(2, 1, duplicate, bytes, 2, output) == -EINVAL,
          "decoder rejects duplicate source slots");
    const std::array<uint32_t, 2> survivors{1, 2};
    const std::array<std::string_view, 2> verified{std::string_view("\x03\x00", 2), "\x8f\x01"};
    check(immutable::erasure::reconstruct_verified(2, 1, survivors, verified, 0, output, 3, sample_identity) == 0 &&
          output == std::array<char, 2>{1, 2}, "verified reconstruction checks the entire logical chunk");
    auto mismatched = verified;
    mismatched[1] = "\x8e\x01";
    check(immutable::erasure::reconstruct_verified(2, 1, survivors, mismatched, 0, output, 3, sample_identity) == -EILSEQ,
          "verified reconstruction rejects inconsistent sources");
}

struct fixture {
    prometheus::Registry repair_metrics_registry;
    observability::io_metrics repair_metrics{repair_metrics_registry};

    double repairs_in_flight(std::string_view policy) const {
        for (const auto& family : repair_metrics_registry.Collect()) {
            if (family.name != "omnistore_chunkserver_immutable_repairs_in_flight") continue;
            for (const auto& metric : family.metric) {
                if (metric.label.size() == 1 && metric.label.front().name == "policy" && metric.label.front().value == policy)
                    return metric.gauge.value;
            }
        }
        return -1;
    }
    std::string bdev = "EE_LogTest";
    std::shared_ptr<immutable::pg> pg;
    std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool;
    std::string expected_data;
    osd::native_chunk_request native_request;
    osd::native_chunk_reply native_reply;
    msg::rpc_controller read_controller;
    size_t range_index{};
    size_t counted_read{};
    size_t native_stage{};
    size_t reclaim_stage{};
    std::vector<std::pair<uint64_t, uint64_t>> ranges;
    spdk_bdev_io_stat before{}, after{};
    std::shared_ptr<repair_channel> ec_target, ec_source;
    bool seal_write_done{};
    std::shared_ptr<immutable::pg::export_scan> export_cursor;
    std::set<immutable::ChunkID> exported;
    bool export_corruption_seen{};

    void inject(spdk_bdev_io_type operation, uint32_t type) {
        const vbdev_error_inject_opts opts{.io_type = operation, .error_type = type,
            .error_num = 1, .corrupt_value = 1};
        check(vbdev_error_inject_error(bdev.data(), &opts) == 0, "arm SPDK error bdev");
    }

    void check_ranges() {
        const auto size = expected_data.size();
        ranges = {{0, size}, {size - 7, UINT64_MAX}, {size, 1}, {UINT64_MAX, 2}, {1, 0}};
        for (uint32_t offset = immutable::checksum::block_size; offset < size; offset += immutable::checksum::block_size)
            ranges.emplace_back(offset - 3, 37);
        std::mt19937 random(54321);
        for (size_t index = 0; index < 64; ++index)
            ranges.emplace_back(random() % size, random() % (2 * immutable::checksum::block_size));
        read_range(ranges.front().first, ranges.front().second, &fixture::check_range);
    }

    void read_range(uint64_t offset, uint64_t length, void (fixture::*callback)()) {
        native_request.set_offset(offset);
        native_request.set_length(length);
        native_reply.Clear();
        pg->native(&native_request, &native_reply, google::protobuf::NewCallback(this, callback), nullptr);
    }

    void check_range() {
        const auto [offset, length] = ranges[range_index++];
        const std::string_view data(expected_data);
        const auto expected = offset >= data.size() ? std::string_view{} : data.substr(offset, length);
        check(!native_reply.state() && native_reply.data() == expected, "range matches original slice", native_reply.state());
        if (range_index < ranges.size()) {
            const auto [next_offset, next_length] = ranges[range_index];
            return read_range(next_offset, next_length, &fixture::check_range);
        }
        native_request.set_offset(123);
        native_request.set_length((1U << 20) + 19);
        native_reply.Clear();
        capture_dma_read = true;
        pg->native(&native_request, &native_reply, google::protobuf::NewCallback(this, &fixture::check_attached_read),
                   &read_controller);
    }

    void check_attached_read() {
        auto bytes = read_controller.take_response_bytes();
        check(!native_reply.state() && native_reply.data().empty() && bytes && observed_dma_read && bytes->dma_owner,
              "verified SPDK read attaches an owning DMA view");
        check(observed_dma_read == bytes->dma_owner->data() && bytes->dma_offset == native_request.offset() &&
              bytes->data.get() == observed_dma_read + bytes->dma_offset && bytes->size == native_request.length() &&
              std::string_view(bytes->data.get(), bytes->size) ==
                  std::string_view(expected_data).substr(native_request.offset(), native_request.length()),
              "read attachment and SPDK use the same underlying address");
        bytes.reset();
        native_corrupt_read();
    }

    void start_native() {
        native_request.set_target_osd(1);
        native_request.set_epoch(1);
        native_request.set_chunk_id(1);
        expected_data.resize(immutable::checksum::max_size - 3);
        std::mt19937 random(12345);
        for (auto& byte : expected_data) byte = static_cast<char>(random());
        set_native_put();
        auto direct = native_request;
        direct.clear_data();
        auto lease = payload_pool->allocate(expected_data.size());
        check(bool(lease), "allocate simulated RDMA receive lease");
        std::memcpy(lease.data(), expected_data.data(), expected_data.size());
        std::memset(lease.data() + expected_data.size(), 0x5a, lease.capacity() - expected_data.size());
        expected_dma_write = lease.data();
        expected_dma_write_bytes = lease.size();
        auto bytes = msg::rpc_payload::from_dma(osd::native_chunk_request::kDataFieldNumber,
                                               std::move(lease), 0, expected_data.size());
        msg::rpc_controller controller;
        check(bytes && controller.attach_payload(msg::rpc_controller::direction::request, direct, std::move(*bytes)),
              "attach DMA lease without materializing the request");
        native_reply.Clear();
        pg->native(&direct, &native_reply, google::protobuf::NewCallback(this, &fixture::check_native), &controller);
        check(payload_pool->stats().blocks_in_use == 1, "write holds its DMA slot across asynchronous I/O");
        osd::native_chunk_reply busy;
        pg->native(&native_request, &busy, google::protobuf::NewCallback(+[] {}), nullptr);
        check(busy.state() == -EBUSY, "in-flight PUT cannot be overwritten", busy.state());
    }

    void set_native_put() {
        native_request.set_operation(osd::native_chunk_request::PUT);
        native_request.clear_offset();
        native_request.clear_length();
        native_request.set_data(expected_data);
        native_request.set_crc32c_le(encode(native_request.data()));
    }

    void native_next() {
        native_reply.Clear();
        pg->native(&native_request, &native_reply,
                   google::protobuf::NewCallback(this, &fixture::check_native), nullptr);
    }

    void check_native() {
        const auto rc = native_reply.state();
        switch (native_stage++) {
        case 0:
            check(!rc, "native DMA PUT", rc);
            check(!expected_dma_write && payload_pool->stats().blocks_in_use == 0,
                  "direct write reaches SPDK and releases the final lease");
            return native_next();
        case 1:
            check(rc == -EEXIST, "identical native PUT is a conflict", rc);
            (*native_request.mutable_data())[0] = 'x';
            native_request.set_crc32c_le(encode(native_request.data()));
            return native_next();
        case 2:
            check(rc == -EEXIST, "different native PUT is a conflict", rc);
            native_request.set_operation(osd::native_chunk_request::READ);
            native_request.clear_data();
            native_request.clear_crc32c_le();
            counted_read = 0;
            return spdk_bdev_get_device_stat(spdk_bdev_get_by_name(bdev.c_str()), &before,
                [](spdk_bdev*, spdk_bdev_io_stat*, void* arg, int result) {
                    check(!result, "native bdev baseline", result);
                    static_cast<fixture*>(arg)->native_range();
                }, this);
        case 3:
            check(rc == -EIO, "native first Flush failure must not ACK", rc);
            return native_next();
        case 4:
            check(rc == -EILSEQ, "native PUT cannot overwrite incomplete state", rc);
            return test_native_metadata(metadata_fault::sync, 1);
        case 5:
            check(rc == -EIO && live_metadata_fault == metadata_fault::none && pg->status(1) == -EAGAIN,
                  "native metadata sync failure must not ACK and must freeze partition", rc);
            return test_native_metadata(metadata_fault::flush, 2);
        case 6:
            check(rc == -EIO && live_metadata_fault == metadata_fault::none && pg->status(1) == -EAGAIN,
                  "native second Flush failure must not ACK and must freeze partition", rc);
            return start_erasure(0);
        default:
            std::abort();
        }
    }

    void native_range() {
        constexpr uint32_t lengths[] = {4096, immutable::checksum::block_size, immutable::checksum::max_size};
        native_request.set_length(lengths[counted_read]);
        native_request.set_offset(counted_read == 0 ? 4096 : 0);
        native_reply.Clear();
        pg->native(&native_request, &native_reply, google::protobuf::NewCallback(this, &fixture::check_native_range), nullptr);
    }

    void check_native_range() {
        check(!native_reply.state() && native_reply.data() == std::string_view(expected_data).substr(native_request.offset(), native_request.length()),
              "native read returns original data", native_reply.state());
        spdk_bdev_get_device_stat(spdk_bdev_get_by_name(bdev.c_str()), &after,
            [](spdk_bdev*, spdk_bdev_io_stat*, void* arg, int rc) {
                check(!rc, "native bdev counters", rc);
                auto* test = static_cast<fixture*>(arg);
                const auto bytes = test->after.bytes_read - test->before.bytes_read;
                const auto expected = test->counted_read == 2 ? immutable::checksum::max_size : immutable::checksum::block_size;
                const auto ops = test->after.num_read_ops - test->before.num_read_ops;
                check(bytes == expected && ops == (test->counted_read == 2 ? 4 : 1), "native range backend I/O");
                std::printf("Native range: request=%llu backend=%llu\n",
                    static_cast<unsigned long long>(test->native_request.length()), static_cast<unsigned long long>(bytes));
                test->before = test->after;
                if (++test->counted_read < 3) return test->native_range();
                test->check_ranges();
            }, this);
    }

    void native_corrupt_read() {
        inject(SPDK_BDEV_IO_TYPE_READ, 3);
        native_request.set_offset(4096);
        native_request.set_length(4096);
        native_reply.Clear();
        pg->native(&native_request, &native_reply,
                   google::protobuf::NewCallback(this, &fixture::check_native_corrupt_read), nullptr);
    }

    void check_native_corrupt_read() {
        check(native_reply.state() == -EILSEQ && native_reply.data().empty(),
              "native range read rejects corrupt payload", native_reply.state());
        inject(SPDK_BDEV_IO_TYPE_READ, 1);
        read_range((1U << 20) - 4, 8, &fixture::check_partial_io_failure);
    }

    void check_partial_io_failure() {
        check(native_reply.state() == -EIO && native_reply.data().empty(),
              "failed multi-cluster read returns no data", native_reply.state());
        native_delete();
    }

    void native_delete() {
        native_request.clear_offset();
        native_request.clear_length();
        native_request.set_operation(osd::native_chunk_request::DELETE);
        native_reply.Clear();
        pg->native(&native_request, &native_reply,
                   google::protobuf::NewCallback(this, &fixture::check_native_delete), nullptr);
    }

    void check_native_delete() {
        check(!native_reply.state(), "native Delete", native_reply.state());
        native_request.set_operation(osd::native_chunk_request::STAT);
        native_reply.Clear();
        pg->native(&native_request, &native_reply, google::protobuf::NewCallback(this, &fixture::check_deleted_stat), nullptr);
    }

    void check_deleted_stat() {
        check(native_reply.state() == -ENOENT, "deleted chunk is absent", native_reply.state());
        set_native_put();
        native_reply.Clear();
        pg->native(&native_request, &native_reply, google::protobuf::NewCallback(this, &fixture::check_native_stale), nullptr);
    }

    void check_native_stale() {
        check(native_reply.state() == -ESTALE, "native tombstone rejects delayed PUT", native_reply.state());
        native_request.set_chunk_id(100);
        native_request.clear_data();
        native_request.clear_crc32c_le();
        native_request.set_operation(osd::native_chunk_request::DELETE);
        native_reply.Clear();
        pg->native(&native_request, &native_reply,
                   google::protobuf::NewCallback(this, &fixture::check_absent_native_delete), nullptr);
    }

    void check_absent_native_delete() {
        check(!native_reply.state(), "native Delete of an absent ID", native_reply.state());
        set_native_put();
        native_reply.Clear();
        pg->native(&native_request, &native_reply,
                   google::protobuf::NewCallback(this, &fixture::check_absent_native_stale), nullptr);
    }

    void check_absent_native_stale() {
        check(native_reply.state() == -ESTALE, "absent ID tombstone rejects late first PUT", native_reply.state());
        owned_reclaim_step();
    }

    void owned_reclaim_step() {
        using operation = osd::native_chunk_request;
        using step = std::tuple<operation::Operation, char, int>;
        static constexpr step cases[] = {
            {operation::RECLAIM, 'a', 0},
            {operation::OWNED_PUT, 'a', -ESTALE},
            {operation::OWNED_PUT, 'b', 0},
            {operation::OWNED_PUT, 'b', 0},
            {operation::OWNED_PUT, 'c', -EEXIST},
            {operation::RECLAIM, 'a', 0},
            {operation::READ, 0, 0},
            {operation::RECLAIM, 'b', 0},
            {operation::RECLAIM, 'b', 0},
            {operation::STAT, 0, -ENOENT},
            {operation::OWNED_PUT, 'b', -ESTALE},
            {operation::OWNED_PUT, 'c', 0},
            {operation::READ, 0, 0},
            {operation::OWNED_PUT, 'd', -EIO},
            {operation::OWNED_PUT, 'e', -EEXIST},
            {operation::RECLAIM, 'e', 0},
            {operation::RECLAIM, 'd', 0},
            {operation::OWNED_PUT, 'd', -ESTALE},
            {operation::OWNED_PUT, 'f', 0},
        };
        if (reclaim_stage == std::size(cases)) {
            set_native_put();
            native_request.clear_attempt_id();
            native_request.set_chunk_id(2);
            inject(SPDK_BDEV_IO_TYPE_FLUSH, 1);
            return native_next();
        }
        const auto [op, owner, expected] = cases[reclaim_stage++];
        native_request.set_chunk_id(reclaim_stage <= 13 ? 101 : 102);
        native_request.set_operation(op);
        native_request.set_attempt_id(owner ? std::string(16, owner) : std::string{});
        native_request.clear_data();
        native_request.clear_crc32c_le();
        native_request.clear_length();
        if (op == operation::OWNED_PUT) {
            native_request.set_data(std::string(5, owner));
            native_request.set_crc32c_le(encode(native_request.data()));
            if (expected == -EIO) inject(SPDK_BDEV_IO_TYPE_WRITE, 1);
        } else if (op == operation::READ) native_request.set_length(5);
        native_reply.Clear();
        pg->native(&native_request, &native_reply, google::protobuf::NewCallback(+[](fixture* self, int result) {
            check(self->native_reply.state() == result, "owned write and conditional reclaim", self->native_reply.state());
            if (self->native_request.operation() == operation::READ) {
                const auto owner = self->reclaim_stage == 7 ? 'b' : 'c';
                check(self->native_reply.data() == std::string(5, owner), "reclaim preserves foreign payload");
            }
            self->owned_reclaim_step();
        }, this, expected), nullptr);
    }

    void test_native_metadata(metadata_fault fault, uint64_t partition) {
        pg->stop([this, fault, partition](int rc) {
            check(!rc, "stop replica after failure", rc);
            pg.reset();
            immutable::create(1, 0, 1, partition, {{.node_id = 1}, {.node_id = 2}, {.node_id = 3}}, payload_pool,
              [this, fault, partition](int result, std::shared_ptr<immutable::pg> replica) {
                  check(!result, "create replica for native metadata failure", result);
                  pg = std::move(replica);
                  native_request.set_pg_id(partition);
                  native_request.set_chunk_id(partition + 2);
                  metadata_flush_bdev = bdev.data();
                  live_metadata_fault = fault;
                  native_next();
              });
        });
    }

    void stop() {
        pg->stop([this](int rc) {
            check(!rc, "stop replica", rc);
            pg.reset();
            payload_pool.reset();
            blobstore_fini([](void*, int rc) {
                check(!rc, "close blobstore", rc);
                core_sharded::stop_all();
                spdk_app_stop(0);
            }, nullptr);
        });
    }

    void require_sealed() {
        check(pg->status(1) == -EAGAIN && pg->status(2) == -EAGAIN && !pg->next_repair_candidate(0),
              "sealed replica rejects both old and future native epochs and stops repair");
        osd::native_chunk_request stale;
        stale.set_target_osd(1);
        stale.set_epoch(1);
        stale.set_chunk_id(1);
        stale.set_operation(osd::native_chunk_request::DELETE);
        osd::native_chunk_reply reply;
        pg->native(&stale, &reply, google::protobuf::NewCallback(+[] {}), nullptr);
        check(reply.state() == -EAGAIN, "sealed replica rejects old DELETE", reply.state());
    }

    void require_staging(const std::shared_ptr<immutable::pg>& staged) {
        check(staged->status(1) == -EAGAIN && staged->status(2) == -EAGAIN && !staged->next_repair_candidate(0),
              "staged replica does not serve either epoch or run ordinary repair");
        staged->seal(2, [](int rc) { check(rc == -EAGAIN, "staging is not source seal evidence", rc); });
        std::shared_ptr<immutable::pg::export_scan> scan;
        check(staged->begin_export(2, scan) == -EAGAIN && !scan, "staging is not exportable");
        osd::native_chunk_request request;
        request.set_target_osd(1);
        request.set_epoch(2);
        request.set_chunk_id(1);
        request.set_operation(osd::native_chunk_request::DELETE);
        osd::native_chunk_reply reply;
        staged->native(&request, &reply, google::protobuf::NewCallback(+[] {}), nullptr);
        check(reply.state() == -EAGAIN, "target epoch native DELETE remains fenced", reply.state());
    }

    void persist_staging() {
        immutable::create(1, 0, 1, 13, {{.node_id = 1}}, payload_pool,
          [this](int rc, std::shared_ptr<immutable::pg> staged) {
              check(!rc, "create target alongside the sealed source", rc);
              require_staging(staged);
              install_staging(staged, 0);
          }, false, {}, 2);
    }

    void install_sample(const std::shared_ptr<immutable::pg>& staged, uint64_t id,
                        std::string_view bytes, std::string_view attempt, immutable::completion done) {
        osd::immutable_config source;
        source.set_epoch(1);
        source.set_format(immutable::variable_config_format | immutable::sealed_config_bit);
        source.add_members(1);
        osd::immutable_record record;
        record.set_epoch(1);
        record.set_chunk_id(id);
        record.set_format(immutable::native_record_format + (attempt.empty() ? 0 : 3));
        record.set_state(id == 2 && bytes.empty() ? osd::immutable_record::DELETED : osd::immutable_record::LIVE);
        record.set_attempt_id(std::string(attempt));
        record.set_size(bytes.size());
        record.set_crc32c_le(encode(bytes));
        const std::array records{immutable::migration::source_record{1, &record, bytes}};
        staged->install_staged_chunk(source, id, records, std::move(done));
    }

    void install_staging(std::shared_ptr<immutable::pg> staged, unsigned step) {
        if (step == 0) inject(SPDK_BDEV_IO_TYPE_WRITE, 1);
        if (step == 1) staging_metadata_fault = metadata_fault::sync;
        if (step == 2) staging_metadata_fault = metadata_fault::flush;
        if (step < 4) {
            return install_sample(staged, 1, "drained before sealing", {}, [this, staged, step](int rc) {
                check(rc == (step < 3 ? -EIO : 0), "install waits for writes, metadata sync and Flush", rc);
                if (step == 1 || step == 2) {
                    check(staging_metadata_fault == metadata_fault::none, "staging metadata fault was injected");
                    staged->read_staged_chunk(1, [](int rc, osd::immutable_record, immutable::dma_buffer data) {
                        check(rc == -EBUSY && !data, "unflushed record is not verified install evidence", rc);
                    });
                }
                install_staging(staged, step + 1);
            });
        }
        install_sample(staged, 1, "conflicting bytes", {}, [](int rc) {
            check(rc == -EEXIST, "staging rejects different data for the same ID", rc);
        });
        install_sample(staged, 2, "", {}, [this, staged](int rc) {
            check(!rc, "install source tombstone", rc);
            install_sample(staged, 2, "late source data", {}, [](int rc) {
                check(rc == -ESTALE, "staged tombstone rejects stale data", rc);
            });
            staged->install_staged_reclaim(3, std::string(16, 'r'), [this, staged](int rc) {
                check(!rc, "install source attempt fence", rc);
                install_ec_staging(staged);
            });
        });
    }

    void install_ec_staging(std::shared_ptr<immutable::pg> replicated) {
        osd::ec_layout layout;
        layout.set_version(1);
        layout.set_data(2);
        layout.set_parity(1);
        immutable::create(1, 0, 1, 5, {{.node_id = 4}, {.node_id = 1}, {.node_id = 2}}, payload_pool,
          [this, replicated, layout](int rc, std::shared_ptr<immutable::pg> staged) {
            check(!rc, "create EC target with changed membership", rc);
            using state = osd::immutable_record;
            osd::immutable_config source;
            source.set_epoch(1);
            source.set_format(immutable::erasure_config_format | immutable::sealed_config_bit);
            for (int node : {3, 1, 2}) source.add_members(node);
            *source.mutable_erasure() = layout;
            auto fragment = [](state::State status, uint32_t slot, std::string_view data) {
                state record;
                record.set_epoch(1);
                record.set_chunk_id(23);
                record.set_format(immutable::erasure_record_format);
                record.set_state(status);
                record.set_size(data.size());
                record.set_crc32c_le(encode(data));
                auto* info = record.mutable_fragment();
                info->set_slot(slot);
                info->set_layout_version(1);
                info->set_original_size(3);
                info->set_content_id(sample_identity.data(), sample_identity.size());
                if (status == state::COMMITTED) for (int node : {1, 2, 3}) record.add_prepared_osds(node);
                return record;
            };
            const auto data = fragment(state::COMMITTED, 0, "\x01\x02");
            const auto corrupt = fragment(state::PREPARED, 2, "\x8f\x02");
            const auto parity = fragment(state::PREPARED, 2, "\x8f\x01");
            using entry = immutable::migration::source_record;
            std::array records{entry{3, &data, "\x01\x02"}, entry{1, nullptr, {}}, entry{2, &corrupt, "\x8f\x02"}};
            staged->install_staged_chunk(source, 23, records, [](int rc) {
                check(rc == -EILSEQ, "EC install rejects checksum-valid data with wrong logical digest", rc);
            });
            records[2] = {2, &parity, "\x8f\x01"};
            staged->install_staged_chunk(source, 23, records, [this, replicated, staged](int rc) {
                check(!rc, "persist reconstructed target EC slot", rc);
                if (std::getenv("OMNI_IMMUTABLE_TEST_CRASH_AFTER_SEAL")) std::_Exit(42);
                staged->stop([this, replicated, staged](int rc) {
                    check(!rc, "close EC target", rc);
                    replicated->stop([this, replicated](int rc) {
                        check(!rc, "close target staging replica", rc);
                        stop();
                    });
                });
            });
          }, false, layout, 2);
    }

    void verify_staged_restore(std::shared_ptr<immutable::pg> staged) {
        staged->read_staged_chunk(1, [this, staged](int rc, osd::immutable_record witness, immutable::dma_buffer data) {
            check(!rc && data && witness.epoch() == 1 && witness.state() == osd::immutable_record::LIVE &&
                  std::string_view(data.data(), witness.size()) == "drained before sealing", "recover target payload and source evidence", rc);
            staged->read_staged_chunk(2, [](int rc, osd::immutable_record witness, immutable::dma_buffer data) {
                check(!rc && !data && witness.epoch() == 1 && witness.state() == osd::immutable_record::DELETED,
                      "recover staged tombstone without payload", rc);
            });
            data = {};
            if (std::getenv("OMNI_IMMUTABLE_TEST_RESTORE_MIGRATION")) {
                verify_migration_proof(*staged, true);
                staged->install_staged_reclaim(1, std::string(16, 'r'), [](int rc) {
                    check(rc == -EROFS, "completed staging rejects further replay mutations", rc);
                });
                if (std::getenv("OMNI_IMMUTABLE_TEST_RESTORE_RETIREMENT"))
                    return verify_retired_source([this, staged] { activate_target(staged); });
                return staged->stop([this, staged](int rc) {
                    check(!rc, "close target with restored completion", rc);
                    verify_sealed_export();
                });
            }
            install_sample(staged, 3, "late reclaimed attempt", std::string(16, 'r'), [staged](int rc) {
                check(!rc, "recovered staged fence discards matching attempt", rc);
                staged->read_staged_chunk(3, [](int rc, osd::immutable_record, immutable::dma_buffer data) {
                    check(rc == -ENOENT && !data, "recovered staged fence prevents resurrection", rc);
                });
            });
            verify_migration_proof(*staged, false);
            start_transfer_replay(staged, 'i');
        });
    }

    using migration_transfer = immutable::migration::transfer;

    void verify_migration_proof(const immutable::pg& staged, bool complete) {
        const std::array<int32_t, 1> members{1};
        auto config = staged.migration_source(2, members, members, ::pg::storage_policy::immutable_all);
        check(config.has_value(), "completion requires a valid staged layout");
        check(staged.migration_completion(*config, std::string(32, 'p')) == (complete ? 0 : -ENOENT),
              "only durable completion can attest replay");
        if (complete) check(staged.migration_completion(*config, std::string(32, 'x')) == -ESTALE,
                            "the same target cannot attest a different permit");
    }

    void start_transfer_replay(std::shared_ptr<immutable::pg> staged, char attempt) {
        const std::array<int32_t, 1> targets{1};
        const std::array<int32_t, 1> wrong_targets{2};
        constexpr auto policy = ::pg::storage_policy::immutable_all;
        check(!staged->migration_source(3, targets, targets, policy) &&
              !staged->migration_source(2, targets, wrong_targets, policy),
              "reject migration work for another target layout");
        auto config = staged->migration_source(2, targets, targets, policy);
        check(config && config->epoch() == 1 && config->format() ==
              (immutable::variable_config_format | immutable::sealed_config_bit),
              "derive sealed predecessor from recovered target layout");
        osd::migration_read_request route;
        route.set_pool_id(1);
        route.set_pg_id(13);
        route.set_source_osd(1);
        route.set_target_osd(1);
        route.set_source_epoch(1);
        route.set_target_epoch(2);
        const std::string permit(32, 'p');
        route.set_permit(permit);
        route.set_replay(std::string(16, attempt));
        route.set_operation(osd::migration_read_request::FENCES);
        osd::migration_read_reply reply;
        if (attempt == 'i') pg->migration_read(route, reply, [](int rc) {
            check(rc == -EACCES, "sealed PG cannot export without a transition permit", rc);
        });
        check(!pg->authorize_export(1, 2, targets, route.permit()), "authorize only the declared migration target");
        route.set_target_osd(2);
        pg->migration_read(route, reply, [](int rc) { check(rc == -EACCES, "undeclared target rejected", rc); });
        route.set_target_osd(1);
        route.set_ordinal(4);
        pg->migration_read(route, reply, [](int rc) { check(rc == -ESTALE, "cannot resume a missing cursor", rc); });
        route.clear_ordinal();
        if (attempt == 'f') {
            metadata_flush_bdev = bdev.data();
            migration_proof_fault = metadata_fault::flush;
        }
        auto source = immutable::migration::remote_source(std::make_shared<migration_channel>(pg, attempt == 'i'), std::move(route));
        auto replay = std::make_shared<migration_transfer>(std::move(*config),
            std::vector<migration_transfer::source>{std::move(source)}, staged, permit);
        pump_transfer(std::move(staged), std::move(replay), attempt, 0);
    }

    void pump_transfer(std::shared_ptr<immutable::pg> staged, std::shared_ptr<migration_transfer> replay,
                       char attempt, unsigned steps) {
        check(steps < 20, "fixture replay consumes bounded steps");
        replay->step([this, staged, replay, attempt, steps](int rc, bool complete) {
            if (rc) {
                check(attempt != 'r' && rc == -EIO && !complete, "failed replay cannot attest transfer completion", rc);
                check(migration_proof_fault == metadata_fault::none, "injected failure reached the completion flush");
                verify_migration_proof(*staged, false);
                replay->step([](int rc, bool complete) {
                    check(rc == -EIO && !complete, "failed replay cannot continue a possibly advanced cursor", rc);
                });
                return start_transfer_replay(staged, attempt == 'i' ? 'f' : 'r');
            }
            if (complete) {
                check(attempt == 'r', "only complete replay attests both sweeps");
                verify_migration_proof(*staged, true);
                if (std::getenv("OMNI_IMMUTABLE_TEST_CRASH_AFTER_MIGRATION")) std::_Exit(42);
                staged->stop([this, staged](int rc) {
                    check(!rc, "close restored target", rc);
                    verify_sealed_export();
                });
            } else pump_transfer(staged, replay, attempt, steps + 1);
        });
    }

    void start_seal() {
        pg->stop([this](int rc) {
            check(!rc, "close previous faulted replica", rc);
            immutable::create(1, 0, 1, 13, {{.node_id = 1}}, payload_pool,
              [this](int rc, std::shared_ptr<immutable::pg> replica) {
                  check(!rc, "create source for placement seal", rc);
                  pg = std::move(replica);
                  pg->seal(2, [](int rc) { check(rc == -ESTALE, "wrong epoch cannot seal", rc); });
                  check(!pg->status(1), "wrong epoch must leave the replica serving");
                  check(pg->begin_export(1, export_cursor) == -EAGAIN && !export_cursor,
                        "unsealed replica cannot export");
                  prepare_export_marker(osd::native_chunk_request::DELETE, 2, &fixture::prepare_export_reclaim);
              });
        });
    }

    void prepare_export_marker(osd::native_chunk_request::Operation operation, uint64_t id,
                               void (fixture::*next)()) {
        native_request.Clear();
        native_request.set_epoch(1);
        native_request.set_chunk_id(id);
        native_request.set_target_osd(1);
        native_request.set_operation(operation);
        if (operation == osd::native_chunk_request::RECLAIM)
            native_request.set_attempt_id(std::string(16, 'r'));
        pg->native(&native_request, &native_reply, google::protobuf::NewCallback(+[](fixture* self, void (fixture::*next)()) {
            check(!self->native_reply.state(), "persist export marker", self->native_reply.state());
            (self->*next)();
        }, this, next), nullptr);
    }

    void prepare_export_reclaim() {
        prepare_export_marker(osd::native_chunk_request::RECLAIM, 3, &fixture::start_seal_write);
    }

    void start_seal_write() {
        native_request.Clear();
        native_request.set_target_osd(1);
        native_request.set_epoch(1);
        native_request.set_chunk_id(1);
        expected_data = "drained before sealing";
        set_native_put();
        pg->native(&native_request, &native_reply, google::protobuf::NewCallback(+[](fixture* self) {
            check(!self->native_reply.state(), "admitted write completes before seal", self->native_reply.state());
            self->seal_write_done = true;
        }, this), nullptr);
        check(!seal_write_done, "fixture must have an admitted write when sealing starts");
        metadata_flush_bdev = bdev.data();
        seal_metadata_fault = metadata_fault::sync;
        pg->seal(1, [this](int rc) {
            check(rc == -EIO && seal_write_done, "seal waits for write and propagates metadata sync failure", rc);
            require_sealed();
            seal_metadata_fault = metadata_fault::flush;
            pg->seal(1, [this](int rc) {
                check(rc == -EIO, "failed Flush must not acknowledge seal", rc);
                require_sealed();
                pg->seal(1, [this](int rc) {
                    check(!rc, "retry persists the seal", rc);
                    pg->seal(1, [](int rc) { check(!rc, "durable seal is idempotent", rc); });
                    persist_staging();
                });
            });
        });
        require_sealed();
        pg->seal(1, [](int rc) { check(rc == -EBUSY, "duplicate seal cannot bypass pending I/O", rc); });
    }

    void verify_sealed_export() {
        check(pg->begin_export(2, export_cursor) == -ESTALE && !export_cursor, "wrong export epoch");
        check(!pg->begin_export(1, export_cursor), "begin export on recovered sealed PG");
        corrupt_next_payload_read = true;
        verify_next_export();
    }

    void verify_next_export() {
        using entry = immutable::pg::export_entry;
        pg->next_export(export_cursor, [this](int rc, std::optional<entry> item) {
            if (rc == -EILSEQ) {
                check(!item && !std::exchange(export_corruption_seen, true), "corrupted source bytes must not be exported");
                return verify_next_export();
            }
            check(!rc, "read next sealed entry", rc);
            if (!item) {
                check(export_corruption_seen && exported == std::set<immutable::ChunkID>{1, 2, 3},
                      "complete scan retains corrupt cursor until retry and transfers every key");
                export_cursor.reset();
                if (std::getenv("OMNI_IMMUTABLE_TEST_CRASH_AFTER_RETIREMENT")) return retire_source();
                return stop();
            }
            check(exported.insert(item->id).second, "export cursor repeated a key");
            if (item->id == 1) {
                check(item->type == entry::kind::record && item->record.state() == osd::immutable_record::LIVE &&
                      item->record.epoch() == 1 && item->payload &&
                      std::string_view(item->payload.data(), item->record.size()) == "drained before sealing",
                      "export verified LIVE payload and identity");
            } else if (item->id == 2) {
                check(item->type == entry::kind::record && item->record.state() == osd::immutable_record::DELETED && !item->payload,
                      "export tombstone without payload");
            } else if (item->id == 3) {
                check(item->type == entry::kind::reclaim && item->reclaimed_attempt == std::string(16, 'r') && !item->payload,
                      "export exact reclaimed attempt without payload");
            }
            item.reset();
            verify_next_export();
        });
    }

    void retire_source() {
        const std::array<int32_t, 1> targets{1};
        const std::string permit(32, 'p');
        check(!pg->authorize_export(1, 2, targets, permit), "restore source authorization before retirement");
        pg->retire_source(1, 2, targets, std::string(32, 'x'), [](int rc) {
            check(rc == -ESTALE, "wrong grant cannot retire the source", rc);
        });
        auto drained = std::make_shared<bool>(false);
        pg->read_export_chunk(1, 1, [drained](int rc, std::optional<immutable::pg::export_entry> entry) {
            check(rc == -EAGAIN && !entry, "in-flight export cannot return data after retirement starts", rc);
            *drained = true;
        });
        check(!*drained, "fixture has a payload read in flight");
        metadata_flush_bdev = bdev.data();
        retirement_metadata_fault = metadata_fault::flush;
        pg->retire_source(1, 2, targets, permit, [this, drained, targets, permit](int rc) {
            check(*drained && rc == -EIO && retirement_metadata_fault == metadata_fault::none,
                  "failed retirement flush cannot acknowledge the retirement barrier", rc);
            std::shared_ptr<immutable::pg::export_scan> scan;
            check(pg->begin_export(1, scan) == -EAGAIN && !scan, "failed retirement stays fenced for retry");
            pg->retire_source(1, 2, targets, permit, [](int rc) {
                check(!rc, "retry persists the same retirement barrier", rc);
                std::_Exit(42);
            });
        });
    }

    void verify_retired_source(std::function<void()> done) {
        require_sealed();
        const std::array<int32_t, 1> targets{1};
        const std::string permit(32, 'p');
        std::shared_ptr<immutable::pg::export_scan> scan;
        check(pg->begin_export(1, scan) == -EAGAIN && !scan && pg->authorize_export(1, 2, targets, permit) == -EAGAIN,
              "recovered retirement prevents reopening exports with the same permit");
        pg->retire_source(1, 2, targets, std::string(32, 'x'), [](int rc) {
            check(rc == -ESTALE, "recovered retirement rejects a different successor grant", rc);
        });
        pg->retire_source(1, 2, targets, permit, [done = std::move(done)](int rc) {
            check(!rc, "recovered retirement acknowledges the same successor", rc);
            done();
        });
    }

    void activate_target(std::shared_ptr<immutable::pg> staged) {
        const std::array<int32_t, 1> members{1};
        check(!staged->matches_activated(2, members, ::pg::storage_policy::immutable_all),
              "completed but unactivated target is not eligible for routing");
        auto config = staged->migration_source(2, members, members, ::pg::storage_policy::immutable_all);
        check(config.has_value(), "activate only the proven predecessor layout");
        const auto source = *config;
        staged->activate_staged(source, std::string(32, 'x'), [](int rc) {
            check(rc == -ESTALE, "wrong grant cannot activate target", rc);
        });
        metadata_flush_bdev = bdev.data();
        seal_metadata_fault = metadata_fault::flush;
        staged->activate_staged(source, std::string(32, 'p'), [staged, source](int rc) {
            check(rc == -EIO && staged->status(2) == -EAGAIN && seal_metadata_fault == metadata_fault::none,
                  "failed activation flush does not open the target", rc);
            staged->activate_staged(source, std::string(32, 'p'), [staged](int rc) {
                check(!rc && !staged->status(2) && staged->status(1) == -EAGAIN,
                      "durable activation accepts the target epoch only", rc);
                std::_Exit(42);
            });
        });
    }

    void verify_activated_target(std::shared_ptr<immutable::pg> target, spdk_blob* config) {
        using operation = osd::native_chunk_request;
        check(!target->status(2) && target->status(1) == -EAGAIN, "recovered target serves only its activated epoch");
        const std::array<int32_t, 1> members{1};
        check(pg->retired() && pg->placement_epoch() == 1, "recovered predecessor remains durably retired");
        check(target->matches_activated(2, members, ::pg::storage_policy::immutable_all) &&
              !target->matches_activated(3, members, ::pg::storage_policy::immutable_all) &&
              !target->matches_activated(2, std::array<int32_t, 1>{2}, ::pg::storage_policy::immutable_all) &&
              !target->matches_activated(2, members, ::pg::storage_policy::immutable_quorum),
              "recovery selects only the activated epoch, membership and policy");
        const auto source = target->migration_source(2, members, members, ::pg::storage_policy::immutable_all);
        check(source.has_value(), "recover predecessor layout to replay activation acknowledgement");
        target->activate_staged(*source, std::string(32, 'x'), [](int rc) {
            check(rc == -ESTALE, "recovered activation still rejects a different permit", rc);
        });
        target->activate_staged(*source, std::string(32, 'p'), [](int rc) {
            check(!rc, "recovered activation acknowledges the same permit", rc);
        });
        operation stat;
        stat.set_operation(operation::STAT);
        stat.set_target_osd(1);
        stat.set_epoch(2);
        stat.set_chunk_id(2);
        osd::native_chunk_reply reply;
        target->native(&stat, &reply, google::protobuf::NewCallback(+[] {}), nullptr);
        check(reply.state() == -ENOENT, "migrated tombstone is not readable after activation", reply.state());
        if (std::getenv("OMNI_IMMUTABLE_TEST_CRASH_AFTER_REPAIR")) {
            const void* proof{};
            size_t proof_size{};
            check(!spdk_blob_get_xattr_value(config, "immutable_migration_complete_v1", &proof, &proof_size) &&
                  proof && proof_size == 32, "read durable target activation proof");
            native_request = stat;
            native_request.set_operation(operation::REPAIR);
            expected_data = "drained before sealing";
            native_request.set_data(expected_data);
            native_request.set_length(expected_data.size());
            native_request.set_crc32c_le(encode(expected_data));
            native_request.set_migration_proof(proof, proof_size);
            target->native(&native_request, &reply, google::protobuf::NewCallback(+[] {}), nullptr);
            check(reply.state() == -ESTALE, "migrated repair cannot resurrect a tombstone", reply.state());
            native_request.set_chunk_id(1);
            native_request.set_migration_proof(std::string(32, 'x'));
            target->native(&native_request, &reply, google::protobuf::NewCallback(+[] {}), nullptr);
            check(reply.state() == -ESTALE, "migrated repair rejects different activation proof", reply.state());
            native_request.set_migration_proof(proof, proof_size);
            native_request.set_epoch(1);
            target->native(&native_request, &reply, google::protobuf::NewCallback(+[] {}), nullptr);
            check(reply.state() == -EAGAIN, "migrated repair rejects stale epoch", reply.state());
            native_request.set_epoch(2);
            native_reply.Clear();
            return target->native(&native_request, &native_reply, google::protobuf::NewCallback(
                +[](fixture* self, std::shared_ptr<immutable::pg>) {
                    check(!self->native_reply.state(), "migrated repair durably rewrites verified bytes", self->native_reply.state());
                    std::_Exit(42);
                }, this, target), nullptr);
        }
        native_request.Clear();
        native_request.set_operation(operation::READ);
        native_request.set_epoch(2);
        native_request.set_target_osd(1);
        native_request.set_chunk_id(1);
        native_request.set_offset(8);
        native_request.set_length(6);
        native_reply.Clear();
        target->native(&native_request, &native_reply, google::protobuf::NewCallback(
          +[](fixture* self, std::shared_ptr<immutable::pg> replica) {
              check(!self->native_reply.state() && self->native_reply.data() == "before",
                    "read migrated bytes after activation and crash", self->native_reply.state());
              replica->stop([self, replica](int rc) {
                  check(!rc, "close activated target", rc);
                  self->stop();
              });
          }, this, target), nullptr);
    }

    void verify_ec_export(std::function<void()> done) {
        pg->seal(1, [this, done = std::move(done)](int rc) mutable {
            check(!rc, "seal recovered EC PG before export", rc);
            check(!pg->begin_export(1, export_cursor), "begin export on sealed EC PG");
            verify_next_ec_export(std::move(done));
        });
    }

    void verify_next_ec_export(std::function<void()> done) {
        using entry = immutable::pg::export_entry;
        pg->next_export(export_cursor, [this, done = std::move(done)](int rc, std::optional<entry> item) mutable {
            check(!rc && item.has_value(), "find committed EC fragment in export scan", rc);
            if (item->id != 23) {
                item.reset();
                return verify_next_ec_export(std::move(done));
            }
            const auto& record = item->record;
            check(item->type == entry::kind::record && record.state() == osd::immutable_record::COMMITTED &&
                  record.fragment().slot() == 2 && record.fragment().content_id() == sample_identity &&
                  record.prepared_osds_size() == 3 && record.prepared_osds(0) == 1 &&
                  record.prepared_osds(1) == 2 && record.prepared_osds(2) == 3 && item->payload &&
                  std::string_view(item->payload.data(), record.size()) == "\x8f\x01",
                  "export preserves EC payload, slot identity and original commit certificate");
            item.reset();
            export_cursor.reset();
            done();
        });
    }

    static constexpr std::pair<uint32_t, uint32_t> erasure_layouts[] = {{2, 1}, {4, 2}, {8, 2}};

    void start_erasure(size_t layout_index) {
        pg->stop([this, layout_index](int rc) {
            check(!rc, "stop replica before testing EC layout", rc);
            pg.reset();
            const auto [data, parity] = erasure_layouts[layout_index];
            osd::ec_layout layout;
            layout.set_version(1);
            layout.set_data(data);
            layout.set_parity(parity);
            std::vector<::pg::osd_info_t> members;
            for (uint32_t index = 0; index < data + parity; ++index)
                members.push_back({.node_id = static_cast<int>(index + 1)});
            std::swap(members.front(), members.back());
            immutable::create(1, 0, 1, 5 + layout_index, members, payload_pool,
              [this, layout_index, members](int result, std::shared_ptr<immutable::pg> replica) {
                  check(!result, "create EC replica", result);
                  pg = std::move(replica);
                  check(pg->matches(members), "EC accepts the configured slot order");
                  auto reordered = members;
                  std::swap(reordered.front(), reordered.back());
                  check(!pg->matches(reordered), "EC rejects reordered slots");
                  native_stage = 0;
                  run_erasure_step(layout_index);
              }, false, layout);
        });
    }

    void run_erasure_step(size_t layout_index) {
        using operation = osd::native_chunk_request;
        const auto [data, parity] = erasure_layouts[layout_index];
        native_request.Clear();
        native_reply.Clear();
        native_request.set_target_osd(1);
        native_request.set_epoch(native_stage == 0 ? 2 : 1);
        native_request.set_pg_id(5 + layout_index);
        native_request.set_chunk_id(native_stage <= 2 || native_stage == 12 ? 20 : native_stage >= 15 ? 22 : 21);
        switch (native_stage) {
        case 0: case 1: case 2: case 3: case 10:
            native_request.set_operation(operation::PREPARE);
            native_request.set_data("abc");
            if (native_stage == 2) inject(SPDK_BDEV_IO_TYPE_FLUSH, 1);
            break;
        case 5: case 6: case 7:
            native_request.set_operation(operation::COMMIT);
            native_request.set_length(3);
            for (uint32_t node = 1; node <= data + parity; ++node)
                native_request.add_prepared_osds(native_stage == 5 && node == 1 ? 2 : node);
            break;
        case 14: case 15: case 16: case 17: case 18:
            native_request.set_operation(operation::REPAIR);
            native_request.set_length(3);
            native_request.set_data(native_stage == 15 ? "bad" : "abc");
            for (uint32_t node = 1; node <= data + parity; ++node) native_request.add_prepared_osds(node);
            if (native_stage == 16 || native_stage == 18) inject(SPDK_BDEV_IO_TYPE_FLUSH, 1);
            break;
        case 4: case 11: case 12: case 13:
            native_request.set_operation(operation::STAT);
            if (native_stage != 13) native_request.set_ec_access_version(1);
            break;
        case 8: case 19:
            native_request.set_operation(operation::READ);
            native_request.set_ec_access_version(1);
            native_request.set_offset(1);
            native_request.set_length(2);
            break;
        case 9:
            native_request.set_operation(operation::DELETE);
            native_request.set_ec_access_version(1);
            break;
        default:
            std::abort();
        }
        if (native_request.operation() == operation::PREPARE || native_request.operation() == operation::COMMIT ||
            native_request.operation() == operation::REPAIR) {
            native_request.set_crc32c_le(encode("abc"));
            auto* fragment = native_request.mutable_fragment();
            fragment->set_layout_version(1);
            fragment->set_slot(native_stage == 1 ? 0 : data + parity - 1);
            fragment->set_original_size(2 * data + 1);
            fragment->set_content_id(std::string(32, native_stage == 6 ? 'b' : 'a'));
        }
        pg->native(&native_request, &native_reply,
          google::protobuf::NewCallback(this, &fixture::check_erasure_step, layout_index), nullptr);
    }

    void check_erasure_step(size_t layout_index) {
        constexpr int expected[] = {-EAGAIN, -EINVAL, -EIO, 0, -ENOENT, -EINVAL, -EEXIST, 0, 0, 0, -ESTALE, -ENOENT,
                                    -ENOENT, -ENOTSUP, -ESTALE, -EINVAL, -EIO, 0, -EIO, 0};
        check(native_reply.state() == expected[native_stage], "EC fragment state transition", native_reply.state());
        if (native_stage == 8 || native_stage == 19) {
            const auto [data, parity] = erasure_layouts[layout_index];
            check(native_reply.data() == "bc" && native_reply.size() == 3 && native_reply.has_fragment() &&
                  native_reply.fragment().slot() == data + parity - 1 &&
                  native_reply.fragment().original_size() == 2 * data + 1 &&
                  native_reply.fragment().content_id() == std::string(32, 'a'), "committed EC fragment range and identity");
        }
        const auto candidate = pg->next_repair_candidate(0);
        check(native_stage < 7 || (native_stage >= 9 && native_stage < 17) ? !candidate :
              candidate == (native_stage < 9 ? 21 : 22), "EC repair index includes only committed fragments");
        if (++native_stage != std::size(expected)) return run_erasure_step(layout_index);
        if (layout_index == 0) return start_ec_repair();
        if (++layout_index != std::size(erasure_layouts)) return start_erasure(layout_index);
        start_quorum();
    }

    void start_ec_repair() {
        osd::ec_layout layout;
        layout.set_version(1);
        layout.set_data(2);
        layout.set_parity(1);
        const std::vector<::pg::osd_info_t> members{{.node_id = 3}, {.node_id = 2}, {.node_id = 1}};
        immutable::create(2, 0, 1, 8, members, payload_pool,
          [this, layout, members](int rc, std::shared_ptr<immutable::pg> source) {
              check(!rc, "create EC repair source", rc);
              ec_source = std::make_shared<repair_channel>(std::move(source), 5, 2);
              immutable::create(3, 0, 1, 9, members, payload_pool,
                [this](int result, std::shared_ptr<immutable::pg> target) {
                    check(!result, "create EC repair target", result);
                    ec_target = std::make_shared<repair_channel>(std::move(target), 5, 3);
                    native_stage = 0;
                    ec_repair_step();
                }, false, layout);
          }, false, layout);
    }

    void ec_repair_step() {
        using operation = osd::native_chunk_request;
        if (native_stage == 2 || native_stage == 4 || native_stage == 5 || native_stage == 7) {
            const bool missing = native_stage == 2;
            if (native_stage == 5) corrupt_next_payload_read = true;
            pg->repair_ec_peer({ec_target, ec_source, {}}, 1, 5, 23, 0, [this](int rc) {
                check(rc == (native_stage == 7 ? -ESTALE : 0), "EC repair completion", rc);
                check(repairs_in_flight("erasure") == 0, "EC repair releases its gauge slot");
                check(!corrupt_next_payload_read && ec_source->reads == (native_stage < 5 ? 1 : 2) && ec_target->writes == ec_source->reads,
                      "EC repair fetches and writes only for missing or corrupt targets");
                if (native_stage++ < 7) return ec_repair_step();
                ec_source->receiver->stop([this](int result) {
                    check(!result, "close EC peer source", result);
                    ec_target->receiver->stop([this](int status) {
                        check(!status, "close EC peer target", status);
                        ec_source.reset();
                        ec_target.reset();
                        start_erasure(1);
                    });
                });
            });
            if (missing) check(repairs_in_flight("erasure") == 1, "missing-fragment repair counts while SPDK IO is pending");
            return;
        }
        native_reply.Clear();
        native_request.Clear();
        native_request.set_pg_id(5);
        native_request.set_pool_id(1);
        native_request.set_chunk_id(23);
        native_request.set_epoch(1);
        auto selected = ec_target->receiver;
        native_request.set_target_osd(3);
        if (native_stage < 2) {
            const bool local = native_stage == 0;
            selected = local ? pg : ec_source->receiver;
            native_request.set_target_osd(local ? 1 : 2);
            native_request.set_operation(operation::REPAIR);
            native_request.set_length(2);
            native_request.set_data(local ? "\x8f\x01" : "\x03\x00", 2);
            native_request.set_crc32c_le(encode(native_request.data()));
            for (int node = 1; node <= 3; ++node) native_request.add_prepared_osds(node);
            auto* identity = native_request.mutable_fragment();
            identity->set_layout_version(1);
            identity->set_slot(local ? 2 : 1);
            identity->set_original_size(3);
            identity->set_content_id(sample_identity.data(), sample_identity.size());
        } else {
            native_request.set_ec_access_version(1);
            native_request.set_operation(native_stage == 3 ? operation::READ : operation::DELETE);
            if (native_stage == 3) native_request.set_length(2);
        }
        selected->native(&native_request, &native_reply, google::protobuf::NewCallback(this, &fixture::check_ec_repair_step), nullptr);
    }

    void check_ec_repair_step() {
        check(!native_reply.state(), "EC repair fixture stage", native_reply.state());
        if (native_stage == 3)
            check(native_reply.data() == "\x01\x02" && native_reply.fragment().slot() == 0,
                  "peer returns exact bytes for the reconstructed slot");
        ++native_stage;
        ec_repair_step();
    }

    void start_quorum() {
        pg->stop([this](int rc) {
            check(!rc, "stop all-ACK replica", rc);
            pg.reset();
            immutable::create(1, 0, 1, 3, {{.node_id = 1}, {.node_id = 2}, {.node_id = 3}}, payload_pool,
              [this](int result, std::shared_ptr<immutable::pg> replica) {
                  check(!result, "create quorum replica", result);
                  pg = std::move(replica);
                  expected_data = "durable prepared payload";
                  native_request.Clear();
                  native_request.set_target_osd(1);
                  native_request.set_epoch(1);
                  native_request.set_pg_id(3);
                  native_request.set_chunk_id(10);
                  native_stage = 0;
                  run_quorum_step();
              }, true);
        });
    }

    void run_quorum_step() {
        using operation = osd::native_chunk_request;
        native_request.clear_data();
        native_request.clear_crc32c_le();
        native_request.clear_prepared_osds();
        native_request.clear_length();
        switch (native_stage) {
        case 0:
            set_native_put();
            break;
        case 1: case 2: case 10: case 16: case 19:
            set_native_put();
            native_request.set_operation(operation::PREPARE);
            if (native_stage == 16) {
                native_request.set_chunk_id(12);
                inject(SPDK_BDEV_IO_TYPE_FLUSH, 1);
            }
            if (native_stage == 19) native_request.set_chunk_id(13);
            break;
        case 3: case 8: case 15: case 18:
            native_request.set_operation(operation::STAT);
            break;
        case 4: case 5: case 6: case 7: case 11: case 20:
            native_request.set_operation(operation::COMMIT);
            native_request.set_length(expected_data.size() + (native_stage == 5));
            native_request.set_crc32c_le(encode(expected_data));
            native_request.add_prepared_osds(2);
            native_request.add_prepared_osds(native_stage == 4 ? 2 : 3);
            if (native_stage == 20) {
                metadata_flush_bdev = bdev.data();
                live_metadata_fault = metadata_fault::flush;
            }
            break;
        case 12: case 13: case 14: case 17:
            set_native_put();
            native_request.set_operation(operation::REPAIR);
            if (native_stage == 13 || native_stage == 14) native_request.set_chunk_id(11);
            native_request.set_length(expected_data.size());
            native_request.add_prepared_osds(2);
            native_request.add_prepared_osds(3);
            break;
        case 9:
            native_request.set_operation(operation::DELETE);
            break;
        default:
            std::abort();
        }
        native_reply.Clear();
        pg->native(&native_request, &native_reply, google::protobuf::NewCallback(this, &fixture::check_quorum_step), nullptr);
    }

    void verify_repair_sender() {
        immutable::create(2, 0, 1, 4, {{.node_id = 1}, {.node_id = 2}, {.node_id = 3}}, payload_pool,
          [this](int result, std::shared_ptr<immutable::pg> target) {
              check(!result, "create repair target", result);
              auto channel = std::make_shared<repair_channel>(std::move(target));
              channel->on_repair_started = [](immutable::pg& receiver) {
                  osd::native_chunk_request remove;
                  remove.set_pool_id(1);
                  remove.set_pg_id(3);
                  remove.set_epoch(1);
                  remove.set_chunk_id(12);
                  remove.set_target_osd(2);
                  remove.set_operation(osd::native_chunk_request::DELETE);
                  osd::native_chunk_reply reply;
                  reply.set_state(-EINPROGRESS);
                  receiver.native(&remove, &reply,
                    google::protobuf::NewCallback(&check_immediate_reply, &reply), nullptr);
                  check(reply.state() == -EBUSY, "delete cannot acknowledge while the target repair is in flight", reply.state());
              };
              check(repairs_in_flight("quorum") == 0, "no repair active before the missing-replica probe");
              pg->repair_peer(channel, 1, 3, 12, 2, [this, channel](int rc) {
                  check(!rc && channel->probes == 1 && channel->writes == 1, "repair sender fills missing replica", rc);
                  check(!channel->on_repair_started, "the concurrent delete was exercised");
                  check(repairs_in_flight("quorum") == 0, "completed repair releases its gauge slot");
                  pg->repair_peer(channel, 1, 3, 12, 2, [this, channel](int rc) {
                      check(!rc && channel->probes == 2 && channel->writes == 1, "existing copy needs no data transfer", rc);
                      check(repairs_in_flight("quorum") == 0, "healthy probe does not count as an active repair");
                      native_request.set_operation(osd::native_chunk_request::READ);
                      native_request.set_target_osd(2);
                      native_request.set_length(expected_data.size());
                      native_reply.Clear();
                      channel->receiver->native(&native_request, &native_reply,
                        google::protobuf::NewCallback(this, &fixture::check_repaired_payload, channel), nullptr);
                  });
              });
              check(repairs_in_flight("quorum") == 1, "missing-replica repair counts while SPDK IO is pending");
          }, true);
    }

    void check_repaired_payload(std::shared_ptr<repair_channel> channel) {
        check(!native_reply.state() && native_reply.data() == expected_data,
              "recipient reads repaired payload before retrying delete", native_reply.state());
        using operation = osd::native_chunk_request;
        native_request.set_operation(operation::DELETE);
        native_request.clear_length();
        native_reply.set_state(-EINPROGRESS);
        channel->receiver->native(&native_request, &native_reply,
          google::protobuf::NewCallback(this, &fixture::check_delete_repair_fence, channel), nullptr);
        check(native_reply.state() == -EINPROGRESS, "delete must be in flight during the repair attempt");
        check_repair_rejected(*channel, -EBUSY);
    }

    static void check_immediate_reply(osd::native_chunk_reply*) {}

    void check_repair_rejected(repair_channel& channel, int expected) {
        using operation = osd::native_chunk_request;
        auto repair = native_request;
        repair.set_operation(operation::REPAIR);
        repair.set_data(expected_data);
        repair.set_length(expected_data.size());
        repair.set_crc32c_le(encode(expected_data));
        repair.add_prepared_osds(2);
        repair.add_prepared_osds(3);
        osd::native_chunk_reply reply;
        reply.set_state(-EINPROGRESS);
        channel.receiver->native(&repair, &reply, google::protobuf::NewCallback(&check_immediate_reply, &reply), nullptr);
        check(reply.state() == expected, "concurrent or late repair must not defeat delete", reply.state());
    }

    void check_delete_repair_fence(std::shared_ptr<repair_channel> channel) {
        check(!native_reply.state(), "retried delete completes durably despite concurrent repair", native_reply.state());
        check_repair_rejected(*channel, -ESTALE);
        check(!channel->receiver->next_repair_candidate(0), "deleted copy is not a repair source");
        native_request.set_operation(osd::native_chunk_request::STAT);
        native_reply.set_state(-EINPROGRESS);
        channel->receiver->native(&native_request, &native_reply,
          google::protobuf::NewCallback(&check_immediate_reply, &native_reply), nullptr);
        check(native_reply.state() == -ENOENT, "deleted copy stays invisible after repair replay", native_reply.state());
        channel->receiver->stop([this](int rc) {
            check(!rc, "close repair target", rc);
            native_request.set_target_osd(1);
            run_quorum_step();
        });
    }

    void check_quorum_step() {
        constexpr int expected[] = {-ENOTSUP, 0, 0, -ENOENT, -EINVAL, -EEXIST, 0, 0, 0, 0, -ESTALE, -ESTALE,
                                    -ESTALE, 0, 0, 0, -EIO, 0, 0, 0, -EIO};
        check(native_reply.state() == expected[native_stage], "quorum state transition", native_reply.state());
        if (native_stage == 8 || native_stage == 15 || native_stage == 18)
            check(native_reply.size() == expected_data.size(), "committed payload becomes visible");
        if (native_stage <= 5 || (native_stage >= 9 && native_stage <= 12))
            check(!pg->next_repair_candidate(0), "prepare and tombstone are not repair sources");
        if (native_stage == 3 || native_stage == 9) {
            pg->read_repair_source(10, [](int rc, osd::immutable_record, immutable::dma_buffer payload) {
                check(rc == -ENOENT && !payload, "prepared data and tombstones cannot be sent as repairs", rc);
            });
        }
        if (native_stage == 6 || native_stage == 7)
            check(pg->next_repair_candidate(0) == 10 && !pg->next_repair_candidate(10),
                  "only durable commit is discovered without duplicates");
        if (native_stage >= 17 && native_stage <= 19)
            check(pg->next_repair_candidate(0) == 11 && pg->next_repair_candidate(11) == 12 &&
                  !pg->next_repair_candidate(12), "cursor visits committed repairs in order");
        if (++native_stage == std::size(expected)) {
            check(pg->status(1) == -EAGAIN, "failed commit flush freezes replica");
            check(!pg->next_repair_candidate(0), "frozen replica cannot source repairs");
            return start_seal();
        }
        if (native_stage == 19) {
            return pg->read_repair_source(12, [this](int rc, osd::immutable_record value, immutable::dma_buffer payload) {
                check(!rc && payload && value.chunk_id() == 12 && value.prepared_osds_size() == 2 &&
                      value.crc32c_le() == encode(expected_data) &&
                      std::string_view(payload.data(), value.size()) == expected_data,
                      "repair source returns verified bytes, identity and evidence", rc);
                payload = {};
                verify_repair_sender();
            });
        }
        run_quorum_step();
    }
};

void start_restore_test(fixture& test) {
    check(core_sharded::get_core_sharded().count() == 1, "restore fixture uses one disk partition");
    const auto* device = spdk_bdev_get_by_name(test.bdev.c_str());
    check(device != nullptr, "find restore fixture device");
    const auto capacity = spdk_bdev_get_num_blocks(device) * spdk_bdev_get_block_size(device);
    check(capacity % object_store::cluster_size == 0, "restore fixture device is cluster aligned");
    g_bs_space = {{0, capacity}};
    struct recovery_state {
        std::vector<localstore::object_blob_index> objects{1};
        spdk_blob* config{};
        spdk_blob* ec_config{};
        spdk_blob* sealed_config{};
        spdk_blob* staged_config{};
        spdk_blob* staged_ec_config{};
        std::string uuid;
    };
    auto state = std::make_shared<recovery_state>();
    blob_scan_handlers handlers;
    localstore::register_object_blob_recovery(handlers, state->objects);
    handlers.emplace(blob_type::immutable_pg, blob_scan_handler{true, [state](uint32_t shard, spdk_blob* blob) {
        const auto attrs = log_xattr::parse_xattr(blob);
        if (!attrs || shard != 0) return -EILSEQ;
        if (attrs->pg == "1.3") state->config = blob;
        if (attrs->pg == "1.5") state->ec_config = blob;
        if (attrs->pg == "1.13") state->sealed_config = blob;
        if (attrs->pg == "1.13.epoch.2") state->staged_config = blob;
        if (attrs->pg == "1.5.epoch.2") state->staged_ec_config = blob;
        return 0;
    }});
    blobstore_load(test.bdev, [&test, state](void*, int rc) {
        check(!rc, "reopen blobstore", rc);
        const auto invoked = core_sharded::get_core_sharded().invoke_on(0, [&test, state] {
            using pool_type = runtime::memory::dma_buffer_pool;
            test.payload_pool = std::make_shared<pool_type>(pool_type::config{
                .block_size = object_store::blob_size, .block_count = 2, .name = "immutable-restore"});
            check(test.payload_pool->init(), "initialize restore DMA pool");
            if (std::getenv("OMNI_IMMUTABLE_TEST_RESTORE_MIGRATION")) {
                check(state->sealed_config && state->staged_config, "recover both migration configurations");
                auto source_objects = state->objects[0].extract("1.13.native");
                auto target_objects = state->objects[0].extract("1.13.epoch.2.native");
                check(!source_objects.empty() && !target_objects.empty(), "recover both migration object namespaces");
                auto result = immutable::restore(1, 0, 1, 13, state->sealed_config, std::move(source_objects.mapped()),
                                                  test.payload_pool, &test.pg);
                check(!result, "reopen sealed source after completed replay", result);
                std::shared_ptr<immutable::pg> staged;
                result = immutable::restore(1, 0, 1, 13, state->staged_config, std::move(target_objects.mapped()),
                                            test.payload_pool, &staged, 2);
                check(!result, "reopen durable target after completed replay", result);
                if (std::getenv("OMNI_IMMUTABLE_TEST_RESTORE_ACTIVATION"))
                    return test.verify_activated_target(std::move(staged), state->staged_config);
                test.require_staging(staged);
                return test.verify_staged_restore(std::move(staged));
            }
            check(state->config != nullptr, "recover quorum config blob");
            auto objects = state->objects[0].extract("1.3.native");
            check(!objects.empty(), "recover quorum object blobs");
            const auto result = immutable::restore(1, 0, 1, 3, state->config, std::move(objects.mapped()),
                                                   test.payload_pool, &test.pg);
            check(!result, "restore quorum replica", result);
            check(test.pg->next_repair_candidate(0) == 11 && test.pg->next_repair_candidate(11) == 12,
                  "rebuild repair index from committed records, excluding tombstone");
            test.pg->read_repair_source(12, [&test, state](int rc, osd::immutable_record value, immutable::dma_buffer payload) {
                check(!rc && payload && std::string_view(payload.data(), value.size()) == "durable prepared payload",
                      "read durable repair source after process restart", rc);
                payload = {};
                test.pg->stop([&test, state](int result) {
                    check(!result, "close restored quorum replica", result);
                    check(state->ec_config != nullptr, "recover EC config blob");
                    auto ec_objects = state->objects[0].extract("1.5.native");
                    check(!ec_objects.empty(), "recover EC object blobs");
                    const auto restored = immutable::restore(1, 0, 1, 5, state->ec_config, std::move(ec_objects.mapped()),
                                                            test.payload_pool, &test.pg);
                    check(!restored && test.pg->erasure(), "restore EC replica", restored);
                    check(test.pg->next_repair_candidate(0) == 22 && test.pg->next_repair_candidate(22) == 23 &&
                          !test.pg->next_repair_candidate(23), "restore EC commit index without tombstones or staged data");
                    test.pg->read_repair_source(23, [&test, state](int result, osd::immutable_record record, immutable::dma_buffer fragment) {
                        check(!result && fragment && record.fragment().slot() == 2 &&
                              record.fragment().content_id() == sample_identity &&
                              std::string_view(fragment.data(), record.size()) == "\x8f\x01",
                              "recover exact EC repair source after process restart", result);
                        fragment = {};
                        test.verify_ec_export([&test, state] {
                          test.pg->stop([&test, state](int rc) {
                            check(!rc && state->sealed_config, "recover sealed config blob", rc);
                            auto sealed_objects = state->objects[0].extract("1.13.native");
                            check(!sealed_objects.empty() && sealed_objects.mapped().size() == 3,
                                  "admitted write and migration markers persisted before seal acknowledgement");
                            rc = immutable::restore(1, 0, 1, 13, state->sealed_config, std::move(sealed_objects.mapped()),
                                                    test.payload_pool, &test.pg);
                            check(!rc, "restore sealed replica", rc);
                            test.require_sealed();
                            test.pg->seal(1, [](int rc) { check(!rc, "restored seal remains idempotent", rc); });
                            check(state->staged_config, "target staging config survives process restart");
                            std::shared_ptr<immutable::pg> staged;
                            rc = immutable::restore(1, 0, 1, 13, state->staged_config, {}, test.payload_pool, &staged);
                            check(rc == -EILSEQ && !staged, "staging cannot recover as an active partition", rc);
                            rc = immutable::restore(1, 0, 1, 13, state->staged_config, {}, test.payload_pool, &staged, 3);
                            check(rc == -EILSEQ && !staged, "staging cannot recover under another epoch", rc);
                            auto staged_objects = state->objects[0].extract("1.13.epoch.2.native");
                            check(!staged_objects.empty() && staged_objects.mapped().size() == 3,
                                  "target payload, tombstone and fence use the target epoch namespace");
                            rc = immutable::restore(1, 0, 1, 13, state->staged_config,
                                                    std::move(staged_objects.mapped()), test.payload_pool, &staged, 2);
                            check(!rc && staged, "recover target beside sealed source", rc);
                            test.require_staging(staged);
                            auto ec_objects = state->objects[0].extract("1.5.epoch.2.native");
                            check(state->staged_ec_config && !ec_objects.empty(), "recover EC staging namespace");
                            std::shared_ptr<immutable::pg> staged_ec;
                            rc = immutable::restore(1, 0, 1, 5, state->staged_ec_config, std::move(ec_objects.mapped()),
                                                    test.payload_pool, &staged_ec, 2);
                            check(!rc && staged_ec && staged_ec->erasure(), "restore staged EC target", rc);
                            staged_ec->read_staged_chunk(23, [&test, staged, staged_ec](int rc, osd::immutable_record evidence,
                                                                                      immutable::dma_buffer payload) {
                                check(!rc && payload && std::string_view(payload.data(), evidence.size()) == std::string_view("\x03\0", 2) &&
                                      evidence.epoch() == 1 && evidence.fragment().slot() == 0 &&
                                      evidence.prepared_osds_size() == 3 && evidence.prepared_osds(2) == 3,
                                      "target slot survives restart without rewriting source commit evidence", rc);
                                payload = {};
                                staged_ec->stop([&test, staged, staged_ec](int rc) {
                                    check(!rc, "close restored EC target", rc);
                                    test.verify_staged_restore(staged);
                                });
                            });
                          });
                        });
                    });
                });
            });
        });
        check(!invoked, "schedule quorum restore on owner shard", invoked);
    }, nullptr, &state->uuid, std::move(handlers));
}

void start_fault_test(void* arg) {
    auto& test = *static_cast<fixture*>(arg);
    core_sharded::construct(core_sharded::system::begin(), core_sharded::system::capacity(), "immutable-test");
    if (std::getenv("OMNI_IMMUTABLE_TEST_RESTORE")) return start_restore_test(test);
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
            test.payload_pool = pool;
            immutable::create(1, 0, 1, 0, {{.node_id = 1}, {.node_id = 2}, {.node_id = 3}}, std::move(pool),
                [&test](int rc, std::shared_ptr<immutable::pg> pg) {
                    check(!rc, "create replica", rc);
                    test.pg = std::move(pg);
                    test.start_native();
                });
        });
    }, nullptr);
}
}

static void migration_merge_tests() {
    using namespace immutable::migration;
    using state = osd::immutable_record;
    using action = merged_chunk::action;
    constexpr uint64_t chunk = 42;
    constexpr uint64_t epoch = ::pg::fixed_placement_epoch;
    osd::immutable_config source;
    source.set_epoch(epoch);
    source.set_format(immutable::quorum_config_format | immutable::sealed_config_bit);
    for (const auto osd : {3, 1, 2}) source.add_members(osd);
    auto make_record = [&](state::State status, uint32_t format, std::string_view bytes, std::string_view attempt = {}) {
        state record;
        record.set_state(status);
        record.set_format(attempt.empty() ? format : format + 3);
        record.set_epoch(epoch);
        record.set_chunk_id(chunk);
        record.set_size(bytes.size());
        record.set_crc32c_le(encode(bytes));
        if (!attempt.empty()) record.set_attempt_id(attempt.data(), attempt.size());
        return record;
    };
    const std::string attempt(16, 'a'), other(16, 'b');
    auto committed = make_record(state::COMMITTED, immutable::quorum_record_format, "abc", attempt);
    committed.add_prepared_osds(1);
    committed.add_prepared_osds(2);
    const auto prepared = make_record(state::PREPARED, immutable::quorum_record_format, "abc", attempt);
    const auto deleted = make_record(state::DELETED, immutable::quorum_record_format, {});
    std::array records{source_record{3, &prepared, "abc"}, source_record{1, &committed, "abc"}, source_record{2, nullptr, {}}};
    merged_chunk result;
    check(merge(source, chunk, std::span(records).first(2), {}, result) == -EINVAL,
          "migration cannot treat a pending source as absent");
    check(!merge(source, chunk, records, {}, result) && result.result == action::data && result.witness == &committed &&
          result.replicated_payload == "abc", "preserve committed replica and original evidence");
    check(!merge(source, chunk, records, std::array<std::string_view, 1>{other}, result) && result.result == action::data,
          "foreign attempt fence does not remove committed data");
    check(!merge(source, chunk, records, std::array<std::string_view, 1>{attempt}, result) && result.result == action::discard,
          "matching reclaim fence wins across sources");
    records[2].record = &deleted;
    check(!merge(source, chunk, records, {}, result) && result.result == action::tombstone && result.witness == &deleted,
          "delete tombstone wins across sources");
    records[2].record = nullptr;
    records[1].record = &prepared;
    check(!merge(source, chunk, records, {}, result) && result.result == action::discard,
          "prepared quorum data cannot be promoted without evidence");
    records[1].record = &committed;
    committed.set_prepared_osds(1, 8);
    check(merge(source, chunk, records, {}, result) == -EILSEQ, "reject a certificate with a foreign OSD");
    committed.set_prepared_osds(1, 2);
    records[1].osd = 2;
    check(merge(source, chunk, records, {}, result) == -ESTALE, "reject misrouted source evidence");
    records[1].osd = 1;
    const auto divergent = make_record(state::PREPARED, immutable::quorum_record_format, "abd", attempt);
    records[0] = {3, &divergent, "abd"};
    check(merge(source, chunk, records, {}, result) == -EILSEQ, "reject divergent checksum-valid replicas");

    source.set_format(immutable::erasure_config_format);
    auto* layout = source.mutable_erasure();
    layout->set_data(2);
    layout->set_parity(1);
    layout->set_version(1);
    auto fragment = [&](state::State status, uint32_t slot, std::string_view bytes) {
        auto record = make_record(status, immutable::erasure_record_format, bytes);
        auto* info = record.mutable_fragment();
        info->set_slot(slot);
        info->set_layout_version(1);
        info->set_original_size(3);
        info->set_content_id(sample_identity.data(), sample_identity.size());
        if (status == state::COMMITTED) for (const auto osd : {1, 2, 3}) record.add_prepared_osds(osd);
        return record;
    };
    const auto data0 = fragment(state::COMMITTED, 0, "\x01\x02");
    const auto parity = fragment(state::PREPARED, 2, "\x8f\x01");
    records = {source_record{3, &data0, "\x01\x02"}, source_record{1, nullptr, {}}, source_record{2, &parity, "\x8f\x01"}};
    check(!merge(source, chunk, records, {}, result) && result.fragment_count == 2 && result.witness == &data0,
          "EC prepared fragment may support reconstruction only with committed witness");
    std::array<char, 2> output{};
    check(!materialize_fragment(*layout, result, 1, output) && output == std::array<char, 2>{3, 0},
          "reconstruct and verify target data slot");
    check(!materialize_fragment(*layout, result, 2, output) && std::string_view(output.data(), output.size()) == "\x8f\x01",
          "verify existing target parity when only K source slots remain");
    const auto bad_parity = fragment(state::PREPARED, 2, "\x8f\x02");
    records[2] = {2, &bad_parity, "\x8f\x02"};
    check(!merge(source, chunk, records, {}, result), "fragment CRC alone cannot authenticate whole EC chunk");
    output = {'x', 'y'};
    check(materialize_fragment(*layout, result, 1, output) == -EILSEQ && output == std::array<char, 2>{'x', 'y'},
          "whole-chunk digest rejects checksum-valid corruption without releasing destination bytes");
    records[2] = {2, nullptr, {}};
    check(merge(source, chunk, records, {}, result) == -ENODATA,
          "committed EC chunk with fewer than K fragments blocks migration");

    auto migrated = fragment(state::MIGRATED, 0, "\x01\x02");
    records = {source_record{3, &migrated, "\x01\x02"}, source_record{1, nullptr, {}},
               source_record{2, &parity, "\x8f\x01"}};
    check(merge(source, chunk, records, {}, result) == -EILSEQ,
          "initial placement cannot export a migrated record");
    source.set_epoch(epoch + 1);
    source.set_format(immutable::erasure_config_format | immutable::activated_config_bit | immutable::sealed_config_bit);
    migrated.set_epoch(source.epoch());
    auto current_parity = parity;
    current_parity.set_epoch(source.epoch());
    records[2].record = &current_parity;
    check(!merge(source, chunk, records, {}, result) && result.witness == &migrated && result.fragment_count == 2,
          "activated placement exports migrated EC evidence without a prepare certificate");
    migrated.mutable_fragment()->set_slot(1);
    check(merge(source, chunk, records, {}, result) == -EILSEQ,
          "activated placement must export the current EC slot");
    migrated.mutable_fragment()->set_slot(0);
    auto current_deleted = make_record(state::DELETED, immutable::erasure_record_format, {});
    current_deleted.set_epoch(source.epoch());
    records[1].record = &current_deleted;
    check(!merge(source, chunk, records, {}, result) && result.result == action::tombstone,
          "native tombstone wins over migrated EC evidence");
}

int main(int argc, char** argv) {
    checksum_tests();
    erasure_reconstruction_tests();
    migration_merge_tests();
    osd::immutable_config config;
    config.set_epoch(1);
    config.add_members(1);
    config.add_members(2);
    config.add_members(3);
    if (immutable::valid_config(config, 1)) return 1;
    config.set_format(immutable::legacy_config_format);
    if (!immutable::valid_config(config, 1) || immutable::valid_config(config, 4)) return 1;
    config.set_members(2, 1);
    if (immutable::valid_config(config, 1)) return 1;
    config.mutable_members()->RemoveLast();
    if (immutable::valid_config(config, 1)) return 1;
    config.set_format(immutable::variable_config_format);
    if (!immutable::valid_config(config, 1) || !immutable::valid_config(config, 2) || immutable::valid_config(config, 3)) return 1;
    config.mutable_members()->RemoveLast();
    if (!immutable::valid_config(config, 1) || immutable::valid_config(config, 2)) return 1;
    if (argc == 1) return 0;
    spdk_app_opts opts{};
    spdk_app_opts_init(&opts, sizeof(opts));
    opts.name = "immutable_write_once_test";
    const int parsed = spdk_app_parse_args(argc, argv, &opts, nullptr, nullptr, nullptr, nullptr);
    if (parsed != SPDK_APP_PARSE_ARGS_SUCCESS) return parsed;
    spdk_iobuf_opts iobuf{};
    iobuf.opts_size = sizeof(iobuf);
    spdk_iobuf_get_opts(&iobuf, sizeof(iobuf));
    iobuf.small_pool_count = 2048;
    iobuf.large_pool_count = 256;
    if (int rc = spdk_iobuf_set_opts(&iobuf)) return rc;
    fixture test;
    observability::set_io_metrics(&test.repair_metrics);
    const auto rc = spdk_app_start(&opts, start_fault_test, &test);
    spdk_app_fini();
    observability::set_io_metrics(nullptr);
    return rc;
}
