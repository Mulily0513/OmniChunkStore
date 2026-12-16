// SPDX-License-Identifier: MulanPSL-2.0
#include "runtime/config/config.h"
#include "runtime/core_sharded.h"
#include "runtime/simple_poller.h"

#include <spdk/event.h>
#include <spdk/env.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <sched.h>

namespace {
void require(bool valid, const char* reason) {
    if (valid) return;
    std::fprintf(stderr, "%s\n", reason);
    std::exit(EXIT_FAILURE);
}

void test_config_snapshot_failure() {
    chunkserver::config::snapshot_state state;
    using values = chunkserver::config::snapshot_state::values;
    const values initial{{"dynamic", "1"}, {"static", "1"}};
    require(state.receive(1, initial, [&](values& candidate) {
        candidate = initial;
        return 0;
    }) == 0 && state.applied() == 1, "initial snapshot was not applied");

    const values updated{{"dynamic", "2"}, {"static", "3"}};
    require(state.receive(2, updated, [](values& candidate) {
        candidate["dynamic"] = "2";
        return -EINVAL;
    }) == -EINVAL, "failed application was accepted");
    require(state.received() == 2 && state.applied() == 1 && state.effective() == initial,
      "failed application changed effective configuration or applied revision");
    require(state.receive(1, initial, [](values&) { return 0; }) == -ESTALE,
      "a snapshot older than the failed application was accepted");
    require(state.receive(2, updated, [](values& candidate) {
        candidate["dynamic"] = "2";
        return 0;
    }) == 0 && state.pending() == std::vector<std::string>{"static"} &&
      state.applied() == 1 && state.effective().at("dynamic") == "2",
      "retry did not apply the dynamic value and preserve the restart requirement");
}

struct fixture {
    spdk_thread* caller{};
    unsigned runs{};
    std::unique_ptr<utils::simple_poller> poller;

    static int poll(void* arg) {
        auto& test = *static_cast<fixture*>(arg);
        require(++test.runs == 1, "poller ran after unregister");
        test.poller->unregister_poller();
        const int rc = spdk_thread_send_msg(test.caller, [](void* arg) {
            auto& test = *static_cast<fixture*>(arg);
            test.poller.reset();
            core_sharded::get_core_sharded().stop();
            spdk_app_stop(0);
        }, arg);
        require(rc == 0, "could not report poller completion");
        return SPDK_POLLER_BUSY;
    }

    static void start(void* arg) {
        auto& test = *static_cast<fixture*>(arg);
        test.caller = spdk_get_thread();
        core_sharded::construct(core_sharded::system::begin(), core_sharded::system::capacity(),
                                "runtime_boundary");
        auto& shards = core_sharded::get_core_sharded();
        auto captured = std::make_shared<int>(1);
        auto weak = std::weak_ptr<int>(captured);
        require(shards.invoke_on(shards.count(), [capture = std::move(captured)] {
            require(false, "invalid-shard task executed");
        }) == -ENODEV, "invalid shard was accepted");
        require(weak.expired(), "rejected task leaked its capture");

        const int rc = shards.invoke_on(0, [&test, &shards] {
            require(spdk_get_thread() == shards.thread_for_shard(0), "wrong owner thread");
            bool inline_call = false;
            require(shards.invoke_on(0, [&] { inline_call = true; }) == 0 && inline_call,
                    "owner-thread dispatch was not inline");
            test.poller = std::make_unique<utils::simple_poller>();
            test.poller->register_poller(poll, &test, 0, "runtime_boundary_test_poller");
        });
        require(rc == 0 && test.runs == 0, "cross-thread task must be queued");
    }
};
} // namespace

int main() {
    test_config_snapshot_failure();

    spdk_app_opts options{};
    spdk_app_opts_init(&options, sizeof(options));
    options.name = "runtime_boundary";
    options.reactor_mask = std::getenv("OMNISTORE_RUNTIME_TEST_CORE_MASK");
    std::string reactor_mask;
    if (!options.reactor_mask) {
        cpu_set_t cores;
        CPU_ZERO(&cores);
        require(sched_getaffinity(0, sizeof(cores), &cores) == 0, "could not read CPU affinity");
        unsigned core = 0;
        while (core < CPU_SETSIZE && !CPU_ISSET(core, &cores)) ++core;
        require(core < CPU_SETSIZE, "no CPU available for Runtime test");
        constexpr char masks[] = "1248";
        reactor_mask = "0x";
        reactor_mask += masks[core % 4];
        reactor_mask.append(core / 4, '0');
        options.reactor_mask = reactor_mask.c_str();
    }
    options.rpc_addr = nullptr;
    options.no_huge = true;
    options.no_pci = true;
    options.mem_size = 1024;
    spdk_iobuf_opts buffers{};
    spdk_iobuf_get_opts(&buffers, sizeof(buffers));
    buffers.small_pool_count = 1024;
    buffers.large_pool_count = 128;
    require(spdk_iobuf_set_opts(&buffers) == 0, "could not size the test iobuf pool");
    fixture test;
    const int rc = spdk_app_start(&options, fixture::start, &test);
    spdk_app_fini();
    return rc || test.runs != 1 ? EXIT_FAILURE : EXIT_SUCCESS;
}
