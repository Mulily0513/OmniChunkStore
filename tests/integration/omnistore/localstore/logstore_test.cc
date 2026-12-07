// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "localstore/core/blob_manager.h"
#include "localstore/logstore/rolling_blob.h"
#include "localstore/storage_manager.h"

#include <spdk/bdev.h>
#include <spdk/event.h>

#include <array>
#include <cstdlib>
#include <string_view>

// The SPDK error bdev module exports the injection routine used by its RPC.
extern "C" {
struct vbdev_error_inject_opts {
    uint32_t io_type;
    uint32_t error_type;
    uint32_t error_num;
    uint64_t error_qd;
    uint64_t corrupt_offset;
    uint8_t corrupt_value;
};
int vbdev_error_inject_error(char* name, const vbdev_error_inject_opts* opts);
}

namespace {
using localstore::log_store;
constexpr auto block = log_store::record_alignment;
constexpr auto blob_size = 1024 * 1024;
constexpr auto capacity = blob_size - block;
constexpr auto disk_size = 256 * 1024 * 1024;
constexpr auto test_blob_type = static_cast<blob_type>(UINT32_MAX);
constexpr int crash_exit = 42;

void check(bool success, const char* operation, int rc = 0) {
    if (success) return;
    fprintf(stderr, "LogStore test failed: %s (%d)\n", operation, rc);
    std::abort();
}

struct fixture {
    std::string bdev = "EE_LogTest";
    std::unique_ptr<log_store> log;
    spdk_blob_id id = 0;
    spdk_blob* handle = nullptr;
    std::unique_ptr<void, decltype(&spdk_free)> memory{nullptr, spdk_free};
    buffer_list small;
    std::array<buffer_list, 2> pair;
    buffer_list large;
    size_t stage = 0;
    size_t visited = 0;
    std::string_view phase;

    void fail_one(spdk_bdev_io_type type) {
        const vbdev_error_inject_opts opts{.io_type = type, .error_type = 1, .error_num = 1};
        check(!vbdev_error_inject_error(bdev.data(), &opts), "inject I/O error");
    }

    void next(int rc = 0) {
        check(rc == 0, "unexpected completion", rc);
        auto complete = [this](void*, int rc) { next(rc); };
        auto written = [this](void*, rblob_rw_result result, int rc) {
            check(!rc && result.start_pos + result.len == log->front_pos(), "append range", rc);
            next();
        };
        switch (stage++) {
        case 0:
            memory.reset(spdk_zmalloc(capacity, block, nullptr, SPDK_ENV_SOCKET_ID_ANY, SPDK_MALLOC_DMA));
            check(bool(memory), "DMA allocation");
            memset(memory.get(), 0x5a, capacity);
            small.append_buffer(spdk_buffer(static_cast<char*>(memory.get()), block));
            pair[0] = small;
            pair[1] = small;
            large.append_buffer(spdk_buffer(static_cast<char*>(memory.get()), capacity - 4 * block));
            log->append_records(pair, written, nullptr);
            break;
        case 1:
            log->read_record(2 * block, [this](log_store::record record, int rc) {
                check(!rc && record.next == 4 * block && record.size == block &&
                    static_cast<unsigned char*>(record.data.get())[0] == 0x5a, "batch read", rc);
                next();
            });
            break;
        case 2:
            log->trim(4 * block, 0, complete, nullptr);
            break;
        case 3:
            fail_one(SPDK_BDEV_IO_TYPE_WRITE);
            log->append_record(large, [this](void*, rblob_rw_result result, int rc) {
                check(rc == -EIO && result.start_pos == 4 * block &&
                      log->front_pos() == 4 * block, "split append failure preserves cursor", rc);
                log->flush(0, [this](void*, int rc) {
                    check(rc == -EIO, "failed handle rejects flush", rc);
                    reopen();
                }, nullptr);
            }, nullptr);
            break;
        case 4:
            log->append_record(large, written, nullptr);
            break;
        case 5:
            log->append_record(small, written, nullptr);
            break;
        case 6:
            log->append_record(small, [this](void*, rblob_rw_result, int rc) {
                check(rc == -ENOSPC, "full ring", rc);
                next();
            }, nullptr);
            break;
        case 7:
            log->flush(0, complete, nullptr);
            break;
        case 8:
            reopen();
            break;
        case 9:
            check(log->back_pos() == 4 * block && log->front_pos() == capacity + 3 * block, "recover wrapped range");
            log->scan(4 * block, [this](uint64_t pos, const log_store::record& result) {
                check(pos == 4 * block || (pos == capacity + block && result.size == block),
                      "scan sequence");
                check(static_cast<const unsigned char*>(result.data.get())[result.size - 1] == 0x5a,
                      "wrapped payload");
                ++visited;
            }, [this](void*, int rc) {
                check(!rc && visited == 2, "scan completes", rc);
                next();
            }, nullptr);
            break;
        case 10:
            if (phase == "trim-fault") {
                fail_one(SPDK_BDEV_IO_TYPE_WRITE);
                log->trim_front(2 * block, [this](void*, int rc) {
                    check(rc == -EIO, "failed trim metadata write reports error", rc);
                    check(log->front_pos() == capacity + 3 * block, "failed trim metadata write preserves cursor");
                    stage = 16;
                    next();
                }, nullptr);
                break;
            }
            log->truncate(capacity + block, 0, complete, nullptr);
            break;
        case 11:
            log->append_record(small, written, nullptr);
            break;
        case 12:
            if (phase == "crash") std::_Exit(crash_exit);
            reopen();
            break;
        case 13:
            check(log->front_pos() == capacity + block, "unflushed append excluded");
            log->read_record(0, [this](log_store::record, int rc) {
                check(rc == -ENOENT, "trimmed record", rc);
                next();
            });
            break;
        case 14:
            // Corrupt a persisted payload without modifying its frame.
            memset(memory.get(), 0, block);
            spdk_blob_io_write(handle, global_io_channel(0), memory.get(),
                (6 * block) / rolling_blob::unit_size, block / rolling_blob::unit_size,
                [](void* arg, int rc) { static_cast<fixture*>(arg)->next(rc); }, this);
            break;
        case 15:
            log->recover([this](void*, int rc) {
                check(rc == -EBADMSG, "recovery detects checksum corruption", rc);
                next();
            }, nullptr);
            break;
        case 16:
            log->close(complete, nullptr);
            break;
        case 17:
            log.reset();
            memory.reset();
            blobstore_fini([](void*, int rc) {
                core_sharded::stop_all();
                spdk_app_stop(rc);
            }, nullptr);
            break;
        case 18:
            check(log->back_pos() == 4 * block && log->front_pos() == capacity + block,
                  "only flushed range survives process exit");
            log->read_record(capacity + block, [this](log_store::record, int rc) {
                check(rc == -ENOENT, "unflushed record after process exit", rc);
                stage = 16;
                next();
            });
            break;
        }
    }

    void reopen() {
        log->close([this](void*, int rc) {
            check(!rc, "close", rc);
            log.reset();
            open_rolling_blob(id, global_blobstore(0), global_io_channel(0),
                [this](void*, rolling_blob* blob, int rc) {
                    check(!rc, "reopen", rc);
                    handle = blob->handle();
                    log = std::make_unique<log_store>(blob);
                    log->recover([this](void*, int rc) { next(rc); }, nullptr);
                }, nullptr);
        }, nullptr);
    }
};

void start(void* arg) {
    auto& test = *static_cast<fixture*>(arg);
    check(buffer_pool_init(), "buffer pool");
    core_sharded::construct(core_sharded::system::begin(), core_sharded::system::capacity(), "logtest");
    if (test.phase == "kv-write" || test.phase == "kv-read") {
        auto finish = [](void*, int rc) {
            check(!rc, "KV shutdown", rc);
            core_sharded::stop_all();
            spdk_app_stop(0);
        };
        auto ready = [&test, finish](void*, int rc) {
            check(!rc, "KV open", rc);
            core_sharded::get_core_sharded().invoke_on(0, [&test, finish] {
                auto* kv = global_storage(0).kvs();
                if (test.phase == "kv-read") {
                    check(kv->get("checkpoint") == std::string(9000, 'v'), "checkpoint survived shutdown");
                    check(kv->get("wal") == "after checkpoint", "WAL replay after checkpoint");
                    storage_fini(finish, nullptr);
                    return;
                }
                kv->put("checkpoint", std::string(9000, 'v'));
                kv->commit([&test, kv, finish](void*, int rc) {
                    check(!rc, "KV commit", rc);
                    test.fail_one(SPDK_BDEV_IO_TYPE_FLUSH);
                    kv->save_checkpoint([kv, finish](void*, int rc) {
                        check(rc == -EIO, "failed checkpoint reports error", rc);
                        check(kv->get("checkpoint") == std::string(9000, 'v'), "checkpoint failure retains state");
                        kv->save_checkpoint([kv, finish](void*, int rc) {
                            check(!rc, "KV checkpoint", rc);
                            kv->put("wal", "after checkpoint");
                            kv->commit([finish](void*, int rc) {
                                check(!rc, "post-checkpoint commit", rc);
                                storage_fini(finish, nullptr);
                            }, nullptr);
                        }, nullptr);
                    }, nullptr);
                }, nullptr);
            });
        };
        if (test.phase == "kv-write") {
            storage_init(test.bdev, "logstore-kv-test", true, ready, nullptr);
        } else {
            g_bs_space = {{0, disk_size}};
            storage_load(test.bdev, ready, nullptr, nullptr);
        }
        return;
    }
    if (test.phase == "recover") {
        g_bs_space = {{0, disk_size}};
        blob_scan_handlers handlers{{test_blob_type, {false, [&test](uint32_t, spdk_blob* blob) {
            test.id = spdk_blob_get_id(blob);
            return 0;
        }}}};
        blobstore_load(test.bdev, [&test](void*, int rc) {
            check(!rc && test.id, "load blobstore after process exit", rc);
            core_sharded::get_core_sharded().invoke_on(0, [&test] {
                test.stage = 18; // Verify the persisted range, then finish.
                open_rolling_blob(test.id, global_blobstore(0), global_io_channel(0),
                    [&test](void*, rolling_blob* blob, int rc) {
                        check(!rc, "open log after process exit", rc);
                        test.log = std::make_unique<log_store>(blob);
                        test.log->recover([&test](void*, int rc) { test.next(rc); }, nullptr);
                    }, nullptr);
            });
        }, nullptr, nullptr, std::move(handlers));
        return;
    }
    blobstore_init(test.bdev, "logstore-test", true, [&test](void*, int rc) {
        check(!rc, "blobstore init", rc);
        core_sharded::get_core_sharded().invoke_on(0, [&test] {
            make_rolling_blob(global_blobstore(0), global_io_channel(0), blob_size,
                [&test](void*, rolling_blob* blob, int rc) {
                    check(!rc, "create blob", rc);
                    test.handle = blob->handle();
                    test.id = spdk_blob_get_id(test.handle);
                    test.log = std::make_unique<log_store>(blob);
                    int status = spdk_blob_set_xattr(test.handle, "type", &test_blob_type,
                                                     sizeof(test_blob_type));
                    check(!status, "set test blob type", status);
                    spdk_blob_sync_md(test.handle, [](void* arg, int rc) {
                        static_cast<fixture*>(arg)->next(rc);
                    }, &test);
                }, nullptr);
        });
    }, nullptr);
}
}

int main(int argc, char** argv) {
    spdk_app_opts opts{};
    spdk_app_opts_init(&opts, sizeof(opts));
    opts.name = "logstore_test";
    const int parsed = spdk_app_parse_args(argc, argv, &opts, nullptr, nullptr, nullptr, nullptr);
    if (parsed != SPDK_APP_PARSE_ARGS_SUCCESS) return parsed;
    spdk_iobuf_opts iobuf{};
    iobuf.opts_size = sizeof(iobuf);
    spdk_iobuf_get_opts(&iobuf, sizeof(iobuf));
    iobuf.small_pool_count = 2048;
    iobuf.large_pool_count = 256;
    if (int rc = spdk_iobuf_set_opts(&iobuf)) return rc;
    fixture test;
    if (auto* phase = std::getenv("LOGSTORE_TEST_PHASE")) test.phase = phase;
    const int rc = spdk_app_start(&opts, start, &test);
    buffer_pool_fini();
    spdk_app_fini();
    return rc;
}
