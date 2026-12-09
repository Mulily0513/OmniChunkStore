// SPDX-License-Identifier: MulanPSL-2.0
#include "pg/mutable/raftgroup/disk_log.h"
#include "localstore/logstore/rolling_blob.h"
#include <cstdlib>

SPDK_LOG_REGISTER_COMPONENT(disk_log)

namespace {
rblob_op_complete pending;
void* pending_arg{};
uint64_t pending_bytes{};
unsigned closes{};
unsigned deletes{};
bool pressure{};
uint64_t trim_position{};

void require(bool condition, const char* message) {
    if (condition) return;
    std::fprintf(stderr, "%s\n", message);
    std::exit(1);
}

void finish_trim(int rc) {
    auto done = std::exchange(pending, {});
    require(static_cast<bool>(done), "no submitted trim");
    done(pending_arg, rc);
}
}

// The fake byte-range store leaves completions pending so the test can drive
// success, failure and shutdown independently of device timing.
namespace localstore {
log_store::log_store(rolling_blob*) {}
log_store::~log_store() = default;
bool log_store::should_trim(float) const { return pressure; }
uint64_t log_store::get_trim_pos(float) const { return trim_position; }
void log_store::trim_back(uint64_t bytes, rblob_op_complete done, void* arg) {
    require(!pending, "overlapping trim submissions");
    pending = std::move(done);
    pending_arg = arg;
    pending_bytes = bytes;
}
void log_store::close(rblob_op_complete done, void* arg) {
    require(!pending, "close raced an asynchronous trim");
    ++closes;
    done(arg, 0);
}
void log_store::remove_blob(spdk_blob_store*, rblob_op_complete done, void* arg) {
    require(!pending && closes == 1, "delete raced trim or ran before close");
    ++deletes;
    done(arg, 0);
}
}

struct disk_log_trim_test_peer {
    static void restore_index(disk_log& log, uint64_t last) {
        for (uint64_t index = 1; index <= last; ++index)
            log.maybe_index(index, {(index - 1) * 4096, 4096, 1});
    }
};

int main() {
    disk_log log(std::make_unique<localstore::log_store>(nullptr));
    disk_log_trim_test_peer::restore_index(log, 4000);
    log.advance_trim_index(1501);
    unsigned queued{};
    log.set_trim_notifier([&] { ++queued; });
    require(queued == 0, "retention threshold is exclusive");
    log.advance_trim_index(1600);
    log.advance_trim_index(1700);
    require(queued == 1, "index advances queued a duplicate trim");
    require(log.run_scheduled_trim() && pending_bytes == 700 * 4096,
            "trim did not preserve the 1000-entry window");

    log.advance_trim_index(2500);
    require(queued == 1 && !log.run_scheduled_trim(), "trim re-entered while in flight");
    finish_trim(-EBUSY);
    require(queued == 2 && log.get_lowest_index() == 1, "failed trim lost retry or advanced index");
    require(log.run_scheduled_trim() && pending_bytes == 1500 * 4096,
            "retry did not observe current trim index");
    log.advance_trim_index(3500);
    finish_trim(0);
    require(queued == 3 && log.get_lowest_index() == 1501, "completion lost newer trim demand");
    require(log.run_scheduled_trim() && pending_bytes == 1000 * 4096, "second trim range is wrong");

    bool closed = false;
    log.stop([&](void*, int rc) {
        require(rc == 0, "close failed");
        closed = true;
        log.remove_blob(nullptr, [](void*, int delete_rc) {
            require(delete_rc == 0, "delete failed");
        }, nullptr);
    }, nullptr);
    require(!closed && closes == 0, "stop completed before trim drained");
    finish_trim(0);
    require(closed && closes == 1 && deletes == 1 && queued == 3, "stop did not drain or resurrected trim");
    require(!log.run_scheduled_trim(), "stale queue entry ran after stop");

    disk_log recovered(std::make_unique<localstore::log_store>(nullptr));
    disk_log_trim_test_peer::restore_index(recovered, 200);
    recovered.advance_trim_index(25);
    pressure = true;
    trim_position = 50 * 4096;
    unsigned recovery_queued{};
    recovered.set_trim_notifier([&] { ++recovery_queued; });
    require(recovery_queued == 1, "attaching recovered log did not queue existing work");
    require(recovered.run_scheduled_trim() && pending_bytes == 25 * 4096,
            "space pressure crossed the safe trim index");
    finish_trim(0);
    require(recovered.get_lowest_index() == 26 && recovery_queued == 1,
            "trim requeued without any reclaimable log");
    std::puts("Raft log trim deduplication, retry, recovery and stop passed");
}
