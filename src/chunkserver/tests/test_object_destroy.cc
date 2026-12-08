// SPDX-License-Identifier: MulanPSL-2.0
#include "localstore/objectstore/object_store.h"

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <vector>

namespace {
int close_error{};
int delete_error{};
std::vector<spdk_blob*> closed;
std::vector<spdk_blob_id> deleted;

void require(bool value, const char* message) {
    if (value) return;
    std::fprintf(stderr, "%s\n", message);
    std::exit(EXIT_FAILURE);
}
}

extern "C" void __wrap_spdk_blob_close(spdk_blob* blob, spdk_blob_op_complete cb, void* arg) {
    closed.push_back(blob);
    cb(arg, std::exchange(close_error, 0));
}

extern "C" void __wrap_spdk_bs_delete_blob(spdk_blob_store*, spdk_blob_id id,
                                         spdk_blob_op_complete cb, void* arg) {
    deleted.push_back(id);
    cb(arg, std::exchange(delete_error, 0));
}

int main() {
    object_store store(nullptr, nullptr);
    auto* origin = reinterpret_cast<spdk_blob*>(uintptr_t{1});
    auto* recovery = reinterpret_cast<spdk_blob*>(uintptr_t{2});
    object_store::object obj{};
    obj.origin.blob = origin;
    obj.origin.blobid = 10;
    obj.recover.blob = recovery;
    obj.recover.blobid = 11;
    object_store::container objects;
    objects.emplace("object", std::move(obj));
    store.load(std::move(objects));

    unsigned calls{};
    int result{};
    auto done = [&](void*, int rc) { ++calls; result = rc; };
    close_error = -EIO;
    store.destroy(done, nullptr);
    require(calls == 1 && result == -EIO && deleted.empty(), "failed close lost the callback or attempted deletion");

    delete_error = -EIO;
    store.destroy(done, nullptr);
    require(calls == 2 && result == -EIO && deleted == std::vector<spdk_blob_id>{10}, "failed delete lost the original Blob");

    store.destroy(done, nullptr);
    require(calls == 3 && result == 0, "destroy did not finish after retry");
    require(closed == std::vector<spdk_blob*>{origin, origin, recovery}, "retry reclosed an already closed Blob");
    require(deleted == std::vector<spdk_blob_id>{10, 10, 11}, "retry skipped or repeated a completed deletion");

    store.destroy(done, nullptr);
    require(calls == 4 && result == 0 && deleted.size() == 3, "completed destroy was not idempotent");
}
