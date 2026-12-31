// SPDX-License-Identifier: MulanPSL-2.0
#include "localstore/storage_manager.h"
#include "localstore/objectstore/blob_recovery.h"
#include "localstore/objectstore/object_store.h"
#include "localstore/logstore/log_store.h"

#include <algorithm>
#include <cstring>
#include "runtime/memory/buffer_pool.h"

#include <spdk/event.h>
#include <spdk/bdev.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>

namespace {
bool reject_next_flush{};
bool truncate_next_write{};
spdk_blob_id partial_log_id{};
}

extern "C" int __real_spdk_bdev_flush(spdk_bdev_desc*, spdk_io_channel*, uint64_t, uint64_t,
                                      spdk_bdev_io_completion_cb, void*);
extern "C" int __wrap_spdk_bdev_flush(spdk_bdev_desc* desc, spdk_io_channel* channel,
                                      uint64_t offset, uint64_t length,
                                      spdk_bdev_io_completion_cb done, void* arg) {
    if (std::exchange(reject_next_flush, false)) return -EIO;
    return __real_spdk_bdev_flush(desc, channel, offset, length, done, arg);
}

extern "C" void __real_spdk_blob_io_writev(spdk_blob*, spdk_io_channel*, iovec*, int, uint64_t, uint64_t,
                                           spdk_blob_op_complete, void*);
extern "C" void __wrap_spdk_blob_io_writev(spdk_blob* blob, spdk_io_channel* channel, iovec* iov,
                                           int count, uint64_t offset, uint64_t length,
                                           spdk_blob_op_complete complete, void* arg) {
    if (!std::exchange(truncate_next_write, false)) {
        __real_spdk_blob_io_writev(blob, channel, iov, count, offset, length, complete, arg);
        return;
    }
    partial_log_id = spdk_blob_get_id(blob);
    struct completion {
        spdk_blob_op_complete fn;
        void* arg;
    };
    auto* context = new completion{complete, arg};
    // Write only the first 4 KiB frame header, then report the payload failure.
    __real_spdk_blob_io_writev(blob, channel, iov, 1, offset, 4096 / 512, [](void* arg, int rc) {
        std::unique_ptr<completion> state(static_cast<completion*>(arg));
        state->fn(state->arg, rc ? rc : -EIO);
    }, context);
}

namespace {
struct smoke {
    struct snapshot_case {
        const char* name;
        uint32_t offset;
        uint32_t logical_size;
        char fill;
    };
    static constexpr uint32_t snapshot_size = 64 * 1024;
    static constexpr snapshot_case snapshot_cases[4] = {
        {"snapshot-empty", 0, 0, 0x00},
        {"snapshot-object", 0, snapshot_size, 0x43},
        {"snapshot-unaligned", 313, 2090, 0x6b},
        {"snapshot-full", 0, object_store::blob_size, 0x55},
    };
    std::string bdev{"LocalStoreSmoke"};
    int result{};
    bool inject_faults{};
    std::unique_ptr<object_store> objects;
    std::unique_ptr<localstore::log_store> log;
    spdk_buffer page;

    void fail(const char* stage, int rc) {
        std::fprintf(stderr, "%s failed: %d\n", stage, rc);
        finish(rc);
    }


    void finish(int rc) {
        if (rc && !result) result = rc;
        core_sharded::get_core_sharded().stop();
        spdk_app_stop(result);
    }

    void close(std::function<void(int)> next) {
        storage_fini([next = std::move(next)](void*, int rc) { next(rc); }, nullptr);
    }

    void reopen() {
        auto indexes = std::make_shared<std::vector<localstore::object_blob_index>>(
            core_sharded::get_core_sharded().count());
        blob_scan_handlers handlers;
        localstore::register_object_blob_recovery(handlers, *indexes);
        storage_load(bdev, [this, indexes](void*, int rc) {
            if (rc) return finish(rc);
            auto& shards = core_sharded::get_core_sharded();
            const int dispatch = shards.invoke_on(0, [this, indexes] {
                auto* kv = global_storage(0).kvs();
                if (kv->get("kept") != "value" || kv->get("removed"))
                    return fail("reopen snapshot fixture KV store", -EIO);
                auto entry = indexes->at(0).extract("smoke");
                if (entry.empty()) return fail("reopen snapshot object namespace", -ENOENT);
                localstore::take_recovered_objects(0, entry.mapped());
                objects.reset(new object_store(storage_manager::open_object_store(0)));
                objects->set_pg("smoke");
                objects->load(std::move(entry.mapped()));
                check_reopened_snapshot();
            });
            if (dispatch) finish(dispatch);
        }, nullptr, nullptr, std::move(handlers));
    }

    void check_reopened_snapshot(size_t index = 0) {
        if (index == std::size(snapshot_cases)) {
            objects->stop([this](void*, int rc) {
                if (rc) return fail("close reopened snapshot object store", rc);
                objects.reset();
                close([this](int rc) {
                    if (!rc) std::puts("LOCALSTORE_SNAPSHOT_REOPEN_PASS");
                    finish(rc);
                });
            }, nullptr);
            return;
        }
        const auto& spec = snapshot_cases[index];
        uint32_t size{};
        if (!objects->stat_size(spec.name, &size) || size != spec.logical_size)
            return fail("reopened snapshot object logical size", -EIO);
        if (spec.logical_size == 0) {
            return check_reopened_snapshot(index + 1);
        }
        auto image = std::shared_ptr<char>(static_cast<char*>(spdk_zmalloc(
            object_store::blob_size, 4096, nullptr, SPDK_ENV_LCORE_ID_ANY, SPDK_MALLOC_DMA)), spdk_free);
        if (!image) return fail("allocate reopened snapshot DMA buffer", -ENOMEM);
        objects->read(spec.name, 0, image.get(), spec.logical_size, [this, image, index, spec](void*, int rc) {
            const bool prefix_zero = std::all_of(image.get(), image.get() + spec.offset,
                                                 [](char byte) { return byte == 0; });
            const bool payload_match = std::all_of(image.get() + spec.offset, image.get() + spec.logical_size,
                                                   [spec](char byte) { return byte == spec.fill; });
            if (rc || !prefix_zero || !payload_match)
                return fail("reopened snapshot object payload", rc ? rc : -EIO);
            check_reopened_snapshot(index + 1);
        }, nullptr);
    }

    void check_kv() {
        auto* kv = global_storage(0).kvs();
        kv->put("kept", "value");
        kv->put("removed", "value");
        kv->put("removed", std::nullopt);
        kv->commit([this](void*, int rc) {
            if (rc) return close([this, rc](int) { finish(rc); });
            storage_flush(0, [this](int rc) {
                close([this, rc](int unload) {
                    if (rc || unload) finish(rc ? rc : unload);
                    else reopen();
                });
            });
        }, nullptr);
    }

    void check_partial_write() {
        localstore::log_store::create(0, 4 * 1024 * 1024, {},
          [this](std::unique_ptr<localstore::log_store> created, int rc) {
            if (rc) return fail("create partial-write log", rc);
            log = std::move(created);
            buffer_list payload;
            payload.append_buffer(page);
            truncate_next_write = true;
            log->append_record(payload, [this](void*, rblob_rw_result, int rc) {
                if (rc != -EIO || truncate_next_write || !partial_log_id)
                    return fail("injected partial log write", rc ? rc : -EIO);
                log->close([this](void*, int rc) {
                    if (rc) return fail("close partial-write log", rc);
                    log.reset();
                    localstore::log_store::open(global_blobstore(0), global_io_channel(0), partial_log_id,
                      [this](std::unique_ptr<localstore::log_store> reopened, int rc) {
                        if (rc) return fail("reopen partial-write log", rc);
                        log = std::move(reopened);
                        log->recover([this](void*, int rc) {
                            if (rc || log->used() != 0) return fail("recover partial-write log", rc ? rc : -EIO);
                            log->close([this](void*, int rc) {
                                if (rc) return fail("close recovered log", rc);
                                log->remove_blob(0, [this](void*, int rc) {
                                    if (rc) return fail("remove recovered log", rc);
                                    log.reset();
                                    buffer_pool_put(page);
                                    check_kv();
                                }, nullptr);
                            }, nullptr);
                        }, nullptr);
                    });
                }, nullptr);
            }, nullptr);
        });
    }

    void close_log(std::function<void()> next) {
        log->close([this, next = std::move(next)](void*, int rc) {
            if (rc) return fail("close log", rc);
            log->remove_blob(0, [this, next](void*, int rc) {
                if (rc) return fail("remove log", rc);
                log.reset();
                next();
            }, nullptr);
        }, nullptr);
    }

    void check_failed_flush() {
        reject_next_flush = true;
        log->flush(0, [this](void*, int rc) {
            if (rc != -EIO || reject_next_flush) return fail("injected flush", rc ? rc : -EIO);
            log->flush(0, [this](void*, int rc) {
                if (rc != -EIO) return fail("flush after failure", rc ? rc : -EIO);
                close_log([this] { check_partial_write(); });
            }, nullptr);
        }, nullptr);
    }

    void check_log() {
        localstore::log_store::create(0, 4 * 1024 * 1024, {},
          [this](std::unique_ptr<localstore::log_store> created, int rc) {
            if (rc) return fail("create log", rc);
            log = std::move(created);
            buffer_list payload;
            payload.append_buffer(page);
            if (inject_faults) {
                std::vector<buffer_list> oversized(log->size() / page.size() + 1, payload);
                int rejected = 0;
                log->append_records(oversized, [](void* arg, rblob_rw_result, int rc) {
                    *static_cast<int*>(arg) = rc;
                }, &rejected);
                if (rejected != -ENOSPC || log->used()) return fail("log capacity", rejected ? rejected : -EIO);
            }
            log->append_record(payload, [this](void*, rblob_rw_result position, int rc) {
                if (rc) return fail("append log record", rc);
                log->flush(0, [this, position](void*, int rc) {
                    if (rc) return fail("flush log", rc);
                    log->read_record(position.start_pos, [this, position](localstore::log_store::record record, int rc) {
                        if (rc || record.size != page.size() ||
                            std::memcmp(record.data.get(), page.get_buf(), page.size()) != 0)
                            return fail("read log record", rc ? rc : -EIO);
                        log->trim(record.next, 0, [this, position](void*, int rc) {
                            if (rc) return fail("trim log", rc);
                            log->read_record(position.start_pos, [this](localstore::log_store::record, int rc) {
                                if (rc != -ENOENT) return fail("read trimmed log", rc ? rc : -EIO);
                                if (inject_faults) return check_failed_flush();
                                close_log([this] {
                                    buffer_pool_put(page);
                                    check_kv();
                                });
                            });
                        }, nullptr);
                    });
                }, nullptr);
            }, nullptr);
        });
    }

    void verify_installed_snapshot(size_t index, std::shared_ptr<char> image) {
        if (index == std::size(snapshot_cases)) {
            objects->stop([this](void*, int rc) {
                if (rc) return fail("close object store", rc);
                objects.reset();
                std::puts("LOCALSTORE_SNAPSHOT_LOGICAL_SIZE_PASS");
                check_log();
            }, nullptr);
            return;
        }
        const auto& spec = snapshot_cases[index];
        std::memset(image.get(), 0, object_store::blob_size);
        if (spec.logical_size > spec.offset) {
            std::memset(image.get() + spec.offset, spec.fill, spec.logical_size - spec.offset);
        }
        objects->install_snapshot(spec.name, image.get(), spec.logical_size, [this, image, index, spec](void*, int rc) {
            uint32_t size{};
            std::string_view metadata;
            if (rc || !objects->stat_size(spec.name, &size) || size != spec.logical_size ||
                objects->get_xattr(spec.name, "size", metadata) || metadata.size() != sizeof(size) ||
                std::memcmp(metadata.data(), &size, sizeof(size)) != 0)
                return fail("install snapshot object logical size", rc ? rc : -EIO);
            if (spec.logical_size == 0) {
                return verify_installed_snapshot(index + 1, image);
            }
            std::memset(image.get(), 0, object_store::blob_size);
            objects->read(spec.name, 0, image.get(), spec.logical_size, [this, image, index, spec](void*, int rc) {
                const bool prefix_zero = std::all_of(image.get(), image.get() + spec.offset,
                                                     [](char byte) { return byte == 0; });
                const bool payload_match = std::all_of(image.get() + spec.offset, image.get() + spec.logical_size,
                                                       [spec](char byte) { return byte == spec.fill; });
                if (rc || !prefix_zero || !payload_match)
                    return fail("read restored snapshot bytes", rc ? rc : -EIO);
                verify_installed_snapshot(index + 1, image);
            }, nullptr);
        }, nullptr);
    }

    void check_snapshot_install() {
        constexpr uint32_t initial_size = 128 * 1024;
        auto image = std::shared_ptr<char>(static_cast<char*>(spdk_zmalloc(
            object_store::blob_size, 4096, nullptr, SPDK_ENV_LCORE_ID_ANY, SPDK_MALLOC_DMA)), spdk_free);
        if (!image) return fail("allocate snapshot DMA image", -ENOMEM);
        std::memset(image.get(), 0x2a, initial_size);
        objects->install_snapshot("snapshot-object", image.get(), initial_size, [this, image](void*, int rc) {
            uint32_t size{};
            if (rc || !objects->stat_size("snapshot-object", &size) || size != initial_size)
                return fail("install new snapshot object size", rc ? rc : -EIO);
            verify_installed_snapshot(0, image);
        }, nullptr);
    }

    void check_object() {
        objects.reset(new object_store(storage_manager::open_object_store(0)));
        objects->set_pg("smoke");
        page = buffer_pool_get();
        if (!page.get_buf()) return fail("allocate DMA page", -ENOMEM);
        std::memset(page.get_buf(), 0x5a, page.size());
        objects->write("object", 0, page.get_buf(), page.size(), [this](void*, int rc) {
            if (rc) return fail("write object", rc);
            std::memset(page.get_buf(), 0, page.size());
            objects->read("object", 0, page.get_buf(), page.size(), [this](void*, int rc) {
                const auto* data = page.get_buf();
                if (rc || !std::all_of(data, data + page.size(), [](char byte) { return byte == 0x5a; }))
                    return fail("read object", rc ? rc : -EIO);
                objects->delete_object("object", [this](void*, int rc) {
                    if (rc) return fail("delete object", rc);
                    check_snapshot_install();
                }, nullptr);
            }, nullptr);
        }, nullptr);
    }

    void run() {
        storage_init(bdev, "localstore-smoke", true, [this](void*, int rc) {
            if (rc) return finish(rc);
            auto& shards = core_sharded::get_core_sharded();
            const int dispatch = shards.invoke_on(0, [this] { check_object(); });
            if (dispatch) finish(dispatch);
        }, nullptr);
    }

};
} // namespace

int main(int argc, char** argv) {
    spdk_app_opts options{};
    spdk_app_opts_init(&options, sizeof(options));
    options.name = "localstore_smoke";
    if (const int rc = spdk_app_parse_args(argc, argv, &options, nullptr, nullptr, nullptr, nullptr);
        rc != SPDK_APP_PARSE_ARGS_SUCCESS) return rc;

    smoke test;
    const char* fault = std::getenv("OMNISTORE_LOCALSTORE_SMOKE_FAULT");
    test.inject_faults = fault && std::strcmp(fault, "1") == 0;
    const int rc = spdk_app_start(&options, [](void* arg) {
        auto& test = *static_cast<smoke*>(arg);
        core_sharded::construct(core_sharded::system::begin(), core_sharded::system::capacity(),
                                "localstore_smoke");
        if (!buffer_pool_init(core_sharded::get_shard_cores())) return test.finish(-ENOMEM);
        test.run();
    }, &test);
    buffer_pool_fini();
    spdk_app_fini();
    if (rc) std::fprintf(stderr, "LocalStore smoke failed: %d\n", rc);
    return rc ? EXIT_FAILURE : EXIT_SUCCESS;
}
