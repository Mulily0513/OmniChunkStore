#include "localstore/logstore/rolling_blob.h"
#include "pg/mutable/raftgroup/disk_log.h"
#include "pg/mutable/raftgroup/raft_log.h"

#include <array>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <vector>

SPDK_LOG_REGISTER_COMPONENT(blob_log)
SPDK_LOG_REGISTER_COMPONENT(disk_log)
SPDK_LOG_REGISTER_COMPONENT(pg_group)
std::unique_ptr<core_sharded> g_core_sharded;

namespace {
void require(bool condition, const char* message) {
    if (condition) return;
    std::fprintf(stderr, "%s\n", message);
    std::exit(EXIT_FAILURE);
}

std::array<std::array<char, buffer_size>, 4> pages{};
size_t pool_available = 0;
size_t pool_gets = 0;
size_t pool_puts = 0;
unsigned readv_calls = 0;
unsigned writev_calls = 0;
unsigned md_read_calls = 0;
unsigned store_read_calls = 0;
unsigned store_append_calls = 0;

void reset_pool(size_t available) {
    pool_available = available;
    pool_gets = 0;
    pool_puts = 0;
}
}  // namespace

spdk_buffer buffer_pool_get() {
    if (pool_available == 0) return {};
    --pool_available;
    const size_t slot = pool_gets % pages.size();
    ++pool_gets;
    return spdk_buffer(pages[slot].data(), buffer_size, 0);
}

void buffer_pool_put(spdk_buffer& sbuf) {
    if (!sbuf.get_buf()) return;
    ++pool_available;
    ++pool_puts;
    sbuf.clear();
}

void storage_flush(uint32_t, std::function<void(int)> done) {
    done(0);
}

namespace observability {
void observe_stage(const char*, const char*, uint64_t, int) noexcept {}
void observe_raft_log_batch(uint64_t) noexcept {}
}  // namespace observability

extern "C" {
void __wrap_spdk_blob_io_readv(spdk_blob*, spdk_io_channel*, iovec*, int, uint64_t, uint64_t,
                               spdk_blob_op_complete, void*) {
    ++readv_calls;
}
void __wrap_spdk_blob_io_writev(spdk_blob*, spdk_io_channel*, iovec*, int, uint64_t, uint64_t,
                                spdk_blob_op_complete, void*) {
    ++writev_calls;
}
void __wrap_spdk_blob_io_read(spdk_blob*, spdk_io_channel*, void*, uint64_t, uint64_t,
                              spdk_blob_op_complete done, void* arg) {
    ++md_read_calls;
    done(arg, 0);
}
spdk_blob_id __wrap_spdk_blob_get_id(spdk_blob*) { return 1; }
}

namespace localstore {
log_store::log_store(rolling_blob*) {}
log_store::~log_store() = default;
bool log_store::should_trim(float) const { return false; }
uint64_t log_store::get_trim_pos(float) const { return 0; }
uint64_t log_store::front_pos() const { return 4096; }
void log_store::append(buffer_list, rblob_rw_complete, void*) { ++store_append_calls; }
void log_store::read(uint64_t, uint64_t, buffer_list, rblob_rw_complete, void*, bool) {
    ++store_read_calls;
}
void log_store::trim_back(uint64_t, rblob_op_complete done, void* arg) { done(arg, 0); }
void log_store::close(rblob_op_complete done, void* arg) { done(arg, 0); }
void log_store::remove_blob(uint32_t, rblob_op_complete done, void* arg) { done(arg, 0); }
}  // namespace localstore

struct disk_log_trim_test_peer {
    static void restore_index(disk_log& log, uint64_t count) {
        for (uint64_t index = 1; index <= count; ++index)
            log.maybe_index(index, {(index - 1) * 4096, 4096, 1});
    }
};

int main() {
    reset_pool(4);
    rolling_blob blob(nullptr, nullptr, 32_MB);
    blob.set_front(rolling_blob::super_size + 16_KB);

    int rw_rc = 0;
    unsigned rw_calls = 0;
    buffer_list short_bl;
    blob.read(rolling_blob::super_size, 8_KB, short_bl,
              [&](void*, rblob_rw_result, int rc) {
                  ++rw_calls;
                  rw_rc = rc;
              },
              nullptr);
    require(rw_calls == 1 && rw_rc == -ENOMEM && readv_calls == 0,
            "rolling_blob::read did not reject short buffer_list with -ENOMEM");

    rw_calls = 0;
    rw_rc = 0;
    blob.append(buffer_list{},
                [&](void*, rblob_rw_result, int rc) {
                    ++rw_calls;
                    rw_rc = rc;
                },
                nullptr);
    require(rw_calls == 1 && rw_rc == -EINVAL && writev_calls == 0,
            "rolling_blob::append did not reject empty buffer_list cleanly");
    rw_calls = 0;
    rw_rc = 0;
    blob.append(buffer_list{},
                [&](void*, rblob_rw_result, int rc) {
                    ++rw_calls;
                    rw_rc = rc;
                },
                nullptr);
    require(rw_calls == 1 && rw_rc == -EINVAL && writev_calls == 0,
            "rolling_blob::append left _appending set after rejecting empty buffer_list");

    reset_pool(1);
    int load_rc = 0;
    unsigned load_calls = 0;
    blob.load(
        [&](void*, int rc) {
            ++load_calls;
            load_rc = rc;
        },
        nullptr,
        [](buffer_list&, uint64_t) { return std::tuple<bool, uint64_t, uint64_t>{false, 0, 0}; },
        8_KB);
    require(load_calls == 1 && load_rc == -ENOMEM && md_read_calls == 1 && readv_calls == 0 &&
                pool_available == 1 && pool_puts == pool_gets,
            "rolling_blob::load did not fail cleanly on buffer exhaustion");

    blob.stop();

    disk_log log(std::make_unique<localstore::log_store>(nullptr));
    disk_log_trim_test_peer::restore_index(log, 2);

    reset_pool(1);
    int read_rc = 0;
    unsigned read_calls = 0;
    log.read(1, 2,
             [&](void*, std::vector<log_entry_t>&& entries, int rc) {
                 ++read_calls;
                 read_rc = rc;
                 require(entries.empty(), "disk_log::read returned entries on -ENOMEM");
             },
             nullptr);
    require(read_calls == 1 && read_rc == -ENOMEM && store_read_calls == 0 &&
                pool_available == 1 && pool_puts == pool_gets,
            "disk_log::read did not return -ENOMEM and release pages on exhaustion");

    reset_pool(1);
    std::vector<log_entry_t> batch(2);
    batch[0].index = 10;
    batch[0].term_id = 1;
    batch[0].size = 0;
    batch[1].index = 11;
    batch[1].term_id = 1;
    batch[1].size = 0;
    int append_rc = 0;
    unsigned append_calls = 0;
    log.append(batch,
               [&](void*, int rc) {
                   ++append_calls;
                   append_rc = rc;
               },
               nullptr);
    require(append_calls == 1 && append_rc == -ENOMEM && store_append_calls == 0 &&
                pool_available == 1 && pool_puts == pool_gets,
            "disk_log::append did not return -ENOMEM and release headers on exhaustion");

    auto* raft_disk = new disk_log(std::make_unique<localstore::log_store>(nullptr));
    raft_log rlog(raft_disk);
    auto first = std::make_shared<raft::entry>();
    first->index = 1;
    first->term = 1;
    first->payload.assign(4096, 'a');
    auto second = std::make_shared<raft::entry>();
    second->index = 2;
    second->term = 1;
    second->payload.assign(4096, 'b');
    rlog.cache_entry(first, nullptr);
    rlog.cache_entry(second, nullptr);

    reset_pool(1);
    int rlog_rc = 0;
    unsigned rlog_calls = 0;
    rlog.disk_append(1, 2, [&](int rc) {
        ++rlog_calls;
        rlog_rc = rc;
    });
    require(rlog_calls == 1 && rlog_rc == -ENOMEM && store_append_calls == 0 &&
                pool_available == 1 && pool_puts == pool_gets,
            "raft_log::disk_append did not return -ENOMEM and release buffers on exhaustion");

    std::puts("log buffer exhaustion guards passed");
    return 0;
}
