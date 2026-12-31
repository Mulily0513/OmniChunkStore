#include "localstore/device_config.h"
#include "localstore/objectstore/blob_recovery.h"
#include "localstore/storage_manager.h"
#include "runtime/memory/buffer_pool.h"

#include <openssl/sha.h>
#include <spdk/event.h>
#include <spdk/thread.h>

#include <array>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <memory>
#include <set>
#include <sstream>
#include <string_view>
#include <vector>

namespace {
struct expectation {
    std::string name;
    uint32_t size{};
    std::string sha256;
    std::string pg;
};

bool read_expectations(const char* path, std::vector<expectation>& expected) {
    std::ifstream stream(path);
    std::set<std::string> names;
    for (std::string line; std::getline(stream, line);) {
        std::istringstream fields(line);
        expectation item;
        std::string extra;
        if (!(fields >> item.name >> item.size >> item.sha256) || (fields >> extra) ||
            !item.size || item.size > object_store::blob_size || item.sha256.size() != SHA256_DIGEST_LENGTH * 2 ||
            item.sha256.find_first_not_of("0123456789abcdef") != std::string::npos || !names.insert(item.name).second)
            return false;
        expected.push_back(std::move(item));
    }
    return stream.eof() && !expected.empty();
}

std::string digest_of(const char* data, size_t size) {
    std::array<unsigned char, SHA256_DIGEST_LENGTH> bytes{};
    SHA256(reinterpret_cast<const unsigned char*>(data), size, bytes.data());
    constexpr std::string_view hex{"0123456789abcdef"};
    std::string digest;
    digest.reserve(bytes.size() * 2);
    for (auto byte : bytes) {
        digest += hex[byte >> 4];
        digest += hex[byte & 15];
    }
    return digest;
}

struct replica_check {
    std::string bdev;
    std::vector<expectation> expected;
    std::vector<localstore::object_blob_index> index{1};
    std::unique_ptr<object_store> objects;
    char* buffer{};
    size_t position{};

    static void finish(int rc) {
        if (rc) std::fprintf(stderr, "Mutable replica verification failed: %d\n", rc);
        core_sharded::get_core_sharded().stop();
        spdk_app_stop(rc);
    }

    void complete(int rc) {
        auto unload = [this, rc](void*, int close_rc) {
            objects.reset();
            storage_fini([rc, close_rc](void*, int unload_rc) {
                const auto result = rc ? rc : close_rc ? close_rc : unload_rc;
                if (!result) std::puts("MUTABLE_LOCAL_REPLICA_CONTENTS_PASS");
                finish(result);
            }, nullptr);
        };
        if (objects) objects->stop(unload, nullptr);
        else unload(nullptr, 0);
    }

    void select_objects() {
        object_store::container selected;
        for (auto& item : expected) {
            for (const auto& [pg, entries] : index.front()) {
                const auto iter = entries.find(item.name);
                if (iter == entries.end() || !iter->second.origin.blob) continue;
                if (!selected.emplace(item.name, iter->second).second || iter->second.logical_size != item.size) {
                    std::fprintf(stderr, "replica object %s in %s: duplicate or size %u, expected %u\n",
                                 item.name.c_str(), pg.c_str(), iter->second.logical_size, item.size);
                    return complete(-EILSEQ);
                }
                item.pg = pg;
            }
            if (item.pg.empty()) {
                std::fprintf(stderr, "replica object %s is missing\n", item.name.c_str());
                return complete(-ENOENT);
            }
        }
        localstore::take_recovered_objects(0, selected);
        objects.reset(new object_store(storage_manager::open_object_store(0)));
        objects->load(std::move(selected));
        read_next();
    }

    void read_next() {
        if (position == expected.size()) return complete(0);
        const auto& item = expected[position];
        objects->read(item.name, 0, buffer, item.size, [this](void*, int rc) {
            const auto& item = expected[position];
            if (rc || digest_of(buffer, item.size) != item.sha256) {
                std::fprintf(stderr, "replica object %s in %s: read status %d or payload mismatch\n",
                             item.name.c_str(), item.pg.c_str(), rc);
                return complete(rc ? rc : -EILSEQ);
            }
            std::printf("verified\t%s\t%s\t%u\t%s\n", item.pg.c_str(), item.name.c_str(), item.size, item.sha256.c_str());
            ++position;
            read_next();
        }, nullptr);
    }

    void run() {
        auto& cores = core_sharded::get_core_sharded();
        if (cores.count() != 1 || !buffer_pool_init(cores.get_shard_cores())) return finish(-EINVAL);
        buffer = static_cast<char*>(spdk_zmalloc(object_store::blob_size, 4096, nullptr, SPDK_ENV_LCORE_ID_ANY, SPDK_MALLOC_DMA));
        if (!buffer) return finish(-ENOMEM);
        blob_scan_handlers handlers;
        localstore::register_object_blob_recovery(handlers, index);
        storage_load(bdev, [this, &cores](void*, int rc) {
            if (rc) return finish(rc);
            if (const int dispatch = cores.invoke_on(0, [this] { select_objects(); }); dispatch) finish(dispatch);
        }, nullptr, nullptr, std::move(handlers));
    }
};
}

int main(int argc, char** argv) {
    const char* bdev = std::getenv("OMNISTORE_TEST_MUTABLE_BDEV");
    const char* layout = std::getenv("OMNISTORE_TEST_MUTABLE_REPLICA_LAYOUT");
    const char* manifest = std::getenv("OMNISTORE_TEST_MUTABLE_REPLICA_EXPECT");
    replica_check check;
    localstore::device_config device;
    if (layout) device.path = layout;
    if (!bdev || !*bdev || !layout || !device.load_layout(1) || !manifest || !read_expectations(manifest, check.expected)) {
        std::fputs("expected bdev name, persisted single-shard layout and nonempty object/size/SHA256 manifest\n", stderr);
        return EXIT_FAILURE;
    }
    check.bdev = bdev;
    spdk_app_opts options{};
    spdk_app_opts_init(&options, sizeof(options));
    options.name = "mutable_replica_check";
    if (const auto rc = spdk_app_parse_args(argc, argv, &options, nullptr, nullptr, nullptr, nullptr);
        rc != SPDK_APP_PARSE_ARGS_SUCCESS) return rc;
    if (options.no_huge) {
        spdk_iobuf_opts iobuf{};
        iobuf.opts_size = sizeof(iobuf);
        spdk_iobuf_get_opts(&iobuf, sizeof(iobuf));
        iobuf.small_pool_count = 2048;
        iobuf.large_pool_count = 256;
        if (const auto rc = spdk_iobuf_set_opts(&iobuf)) return rc;
    }
    const auto rc = spdk_app_start(&options, [](void* arg) {
        core_sharded::construct(core_sharded::system::begin(), core_sharded::system::capacity(), "mutable_replica_check");
        static_cast<replica_check*>(arg)->run();
    }, &check);
    spdk_free(check.buffer);
    buffer_pool_fini();
    spdk_app_fini();
    return rc ? EXIT_FAILURE : EXIT_SUCCESS;
}
