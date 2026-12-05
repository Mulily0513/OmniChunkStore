// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "localstore/core/blob_read.h"
#include <cstdio>
#include <cstdlib>
#include <vector>

static void require(bool ok, const char* message) {
    if (!ok) { std::fprintf(stderr, "%s\n", message); std::exit(EXIT_FAILURE); }
}

struct request {
    char* data;
    uint64_t offset, length;
    spdk_blob_op_complete done;
    void* arg;
};
static std::vector<request> pending;
static uint64_t bytes_per_unit = 512;
static bool synchronous = false;
static bool mixed = false;
static int synchronous_error = 0;

static void finish(size_t index, int rc) {
    auto op = pending.at(index);
    require(op.done != nullptr, "duplicate child completion");
    pending[index].done = nullptr;
    if (!rc) {
        for (uint64_t i = 0; i < op.length * bytes_per_unit; ++i)
            op.data[i] = static_cast<char>((op.offset * bytes_per_unit + i) % 251);
    }
    op.done(op.arg, rc);
}

extern "C" void spdk_blob_io_read(spdk_blob*, spdk_io_channel*, void* data,
                                  uint64_t offset, uint64_t length,
                                  spdk_blob_op_complete done, void* arg) {
    pending.push_back({static_cast<char*>(data), offset, length, done, arg});
    if (synchronous || (mixed && pending.size() % 2 == 1))
        finish(pending.size() - 1, synchronous_error);
}

struct result {
    int calls = 0, rc = 0;
    static void done(void* arg, int rc) {
        auto* self = static_cast<result*>(arg);
        ++self->calls; self->rc = rc;
    }
};

int main() {
    std::vector<char> buffer(4 * 1024 * 1024);
    result out;
    localstore::read_blob_clusters(nullptr, nullptr, buffer.data(), 6, 14, 8, 512,
                                  result::done, &out);
    require(pending.size() == 3 && out.calls == 0, "cluster reads not all submitted concurrently");
    require(pending[0].offset == 6 && pending[0].length == 2 &&
            pending[1].offset == 8 && pending[1].length == 8 &&
            pending[2].offset == 16 && pending[2].length == 4, "cluster boundaries incorrect");
    require(pending[1].data == buffer.data() + 1024 &&
            pending[2].data == buffer.data() + 5120, "child buffers overlap or have gaps");
    finish(2, 0); finish(0, 0);
    require(out.calls == 0, "read released caller before all children completed");
    finish(1, 0);
    require(out.calls == 1 && out.rc == 0, "aggregate read completion missing");
    for (uint64_t i = 0; i < 14 * 512; ++i)
        require(buffer[i] == static_cast<char>((6 * 512 + i) % 251), "assembled bytes incorrect");

    pending.clear(); out = {};
    localstore::read_blob_clusters(nullptr, nullptr, buffer.data(), 0, 8192, 2048, 512,
                                  result::done, &out);
    require(pending.size() == 4, "4 MiB read was not split into four 1 MiB operations");
    finish(0, -EIO); finish(3, -ENOMEM); finish(2, 0);
    require(out.calls == 0, "error freed buffers while another child was in flight");
    finish(1, 0);
    require(out.calls == 1 && out.rc == -EIO, "first error was hidden or duplicated");

    synchronous = true;
    for (int error : {0, -ENOMEM}) {
        pending.clear(); out = {}; synchronous_error = error;
        localstore::read_blob_clusters(nullptr, nullptr, buffer.data(), 6, 14, 8, 512,
                                      result::done, &out);
        require(pending.size() == 3 && out.calls == 1 && out.rc == error,
                "synchronous completion/failure lost submission pin");
    }
    synchronous = false;
    mixed = true; synchronous_error = 0; pending.clear(); out = {};
    localstore::read_blob_clusters(nullptr, nullptr, buffer.data(), 6, 14, 8, 512,
                                  result::done, &out);
    require(pending.size() == 3 && out.calls == 0,
            "mixed synchronous/asynchronous completion acknowledged early");
    finish(1, 0);
    require(out.calls == 1 && out.rc == 0, "mixed completion lost the outstanding child");
    mixed = false;
    for (uint64_t length : {uint64_t{0}, uint64_t{8}}) {
        pending.clear(); out = {};
        localstore::read_blob_clusters(nullptr, nullptr, buffer.data(), 0, length, 8, 512,
                                      result::done, &out);
        require(pending.size() == 1 && out.calls == 0, "single-cluster fast path changed");
        finish(0, 0);
        require(out.calls == 1 && out.rc == 0, "single-cluster completion failed");
    }
    pending.clear(); out = {};
    localstore::read_blob_clusters(nullptr, nullptr, buffer.data(), UINT64_MAX, 2, 8, 512,
                                  result::done, &out);
    require(out.calls == 1 && out.rc == -EINVAL && pending.empty(), "overflow accepted");
    out = {};
    localstore::read_blob_clusters(nullptr, nullptr, buffer.data(), 0, 1, 0, 512,
                                  result::done, &out);
    require(out.calls == 1 && out.rc == -EINVAL && pending.empty(), "zero cluster size accepted");
    std::puts("Blob cluster read fanout/buffer/error/lifetime regression passed");
}
