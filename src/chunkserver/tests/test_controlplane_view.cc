// SPDX-License-Identifier: MulanPSL-2.0
#include "service/controlplane/controlplane.h"
#include "transport/rpc/connect_cache.h"
#include "transport/rpc/rpc_client.h"
#include "transport/rpc/server.h"

#include <boost/property_tree/ptree.hpp>
#include <spdk/event.h>
#include <netinet/in.h>

#include <cstdlib>
#include <iostream>

namespace {
void require(bool valid, const char* reason) {
    if (valid) return;
    std::cerr << reason << '\n';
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

void test_transport_policy() {
    using msg::transport_type;
    boost::property_tree::ptree settings;
    settings.put("transport_mode", "tcp");
    settings.put("osd_address", "127.0.0.1");
    msg::rpc_server listener;
    require(listener.configure(settings), "legacy TCP listener configuration was rejected");
    msg::rpc_client legacy{"legacy-tcp", nullptr, settings, 0};
    require(legacy.legacy_transport() == transport_type::tcp &&
      legacy.supports(transport_type::tcp) && !legacy.supports(transport_type::rdma),
      "legacy TCP initialized the wrong backend");

    settings.put("communication.replication.transport", "auto");
    msg::rpc_client automatic{"auto-tcp", nullptr, settings, 0};
    require(automatic.supports(transport_type::tcp) && !automatic.supports(transport_type::rdma),
      "auto without an RDMA device did not select only TCP");
    unsigned notifications = 0;
    automatic.emplace_connection({transport_type::rdma, "127.0.0.1", 9009},
      [&notifications](bool ok, msg::rpc_client::connection_ptr channel) {
          require(!ok && !channel, "unsupported RDMA endpoint was dialed");
          ++notifications;
      });
    require(notifications == 1, "unsupported endpoint did not complete exactly once");

    require(!msg::permits(msg::transport_policy::rdma, transport_type::tcp),
      "forced RDMA permits TCP fallback");
    require(msg::preferred_transport(msg::transport_policy::automatic, true) == transport_type::rdma,
      "auto does not prefer available RDMA");
    settings.put("communication.replication.rpc", "grpc");
    try {
        msg::rpc_client invalid{"invalid-grpc", nullptr, settings, 0};
        require(false, "replication accepted gRPC");
    } catch (const std::invalid_argument&) {
    }
}
}

struct controlplane_test {
    static void run() {
        test_config_snapshot_failure();
        controlplane control({}, 1, true, std::chrono::seconds{1});
        control._id = 7;
        msg::GetOsdMapResponse osds;
        osds.set_osdmapversion(12);
        auto* self = osds.add_osds();
        self->set_osdid(7);
        self->set_address("127.0.0.1");
        (*self->mutable_sharded_ports())[0].set_port(9009);
        require(control.process_osd_map(osds), "authoritative OSD map rejected");
        require(control.get_osd_addr(7, 0).second == 9009, "endpoint was not published");
        require(control.get_osd_addr(7, 1).second == 0, "absent shard resolved");
        require(control.get_osd_addr(8, 0).second == 0, "absent OSD resolved");
        auto out_of_order = osds;
        out_of_order.set_osdmapversion(11);
        out_of_order.clear_osds();
        require(!control.process_osd_map(out_of_order), "out-of-order map accepted");
        require(control.get_osd_addr(7, 0).second == 9009, "out-of-order map removed endpoint");

        auto replacement = osds;
        replacement.set_osdmapversion(13);
        auto& replaced_shard = (*replacement.mutable_osds(0)->mutable_sharded_ports())[0];
        replaced_shard.set_port(9010);
        auto* tcp = replaced_shard.add_endpoints();
        tcp->set_transport(msg::ENDPOINT_TRANSPORT_TCP);
        tcp->set_address("127.0.0.1");
        tcp->set_port(9010);
        auto* rdma = replaced_shard.add_endpoints();
        rdma->set_transport(msg::ENDPOINT_TRANSPORT_RDMA);
        rdma->set_address("192.0.2.10");
        rdma->set_port(9011);
        require(control.process_osd_map(replacement), "replacement OSD map rejected");
        require(!control.process_osd_map(osds), "old map accepted after replacement");
        require(control.get_osd_addr(7, 0).second == 9010, "old map restored the old port");
        const auto snapshot = std::atomic_load(&control._routing);
        const auto& endpoints = snapshot->at(7).sharded_ports.at(0).endpoints;
        require(endpoints == std::vector<msg::endpoint>{
          {msg::transport_type::tcp, "127.0.0.1", 9010},
          {msg::transport_type::rdma, "192.0.2.10", 9011}}, "typed endpoints were not retained");

        msg::GetPgMapResponse map;
        (*map.mutable_errorcode())[1] = msg::GetPgMapErrorCode::pgMapGetOk;
        (*map.mutable_poolid_pgmapversion())[1] = 4;
        auto* pg = (*map.mutable_pgs())[1].add_pi();
        pg->set_pgid(0);
        pg->set_version(1);
        pg->add_osdid(7);
        pg->add_osdid(8);
        control.process_pg_map(map);
        require(control._pools.at(1).applied == -1, "missing peer incorrectly acknowledged pool version");
        require(control._pools.at(1).pending == 0, "failed update left pool pending forever");

        pg->clear_osdid();
        pg->add_osdid(8);
        control.process_pg_map(map);
        require(control._pools.at(1).applied == 4, "same-version retry was skipped");

        (*map.mutable_poolid_pgmapversion())[1] = 3;
        control.process_pg_map(map);
        require(control._pools.at(1).applied == 4, "stale PG map overwrote applied version");
        control.process_pg_map(msg::GetPgMapResponse{});
        require(!control._pools.contains(1), "deleted empty pool was not removed");
    }
};

struct connect_cache_test {
    struct channel final : msg::rpc_connection {
        void CallMethod(const google::protobuf::MethodDescriptor*, google::protobuf::RpcController*,
                        const google::protobuf::Message*, google::protobuf::Message*,
                        google::protobuf::Closure*) override {}
    };

    static void run() {
        core_sharded runtime{core_sharded::system::core_iterator{0}, 0, "cache-test"};
        boost::property_tree::ptree settings;
        settings.put("transport", "tcp");
        connect_cache cache{runtime, settings};
        cache._shard_count = 1;
        cache._clients.push_back(std::make_unique<msg::rpc_client>("cache-test", nullptr, settings, 0));
        cache._cache.resize(1);
        cache._pending.resize(1);
        cache._advertised.resize(1);
        cache._inflight_dials.resize(1, 2);
        cache._stopping.resize(1);
        cache._backend_dials.resize(1);

        auto obsolete = std::make_shared<connect_cache::pending_connection>();
        auto current = std::make_shared<connect_cache::pending_connection>();
        obsolete->endpoints.push_back({msg::transport_type::rdma, "127.0.0.1", 9009});
        current->endpoints.push_back({msg::transport_type::tcp, "127.0.0.1", 9010});
        auto previous_channel = std::make_shared<channel>();
        auto current_channel = std::make_shared<channel>();
        unsigned notifications = 0;
        obsolete->listeners.push_back([&](bool ok, msg::rpc_connection* result) {
            require(!ok && !result, "superseded dial returned its old channel");
            ++notifications;
        });
        const connect_cache::remote_shard first{7, 0};
        const connect_cache::remote_shard second{7, 1};
        cache._pending[0][first] = current;
        current->listeners.push_back([&](bool ok, msg::rpc_connection* result) {
            require(ok && result == current_channel.get(), "current dial did not publish its channel");
            ++notifications;
        });
        cache.finish_dial(0, first, current, 0, true, current_channel);
        cache.finish_dial(0, first, obsolete, 0, true, previous_channel);
        require(cache.get_connect(0, 7) == current_channel && notifications == 2 &&
          cache._inflight_dials[0] == 0, "late completion overwrote the current route or leaked a dial");
        require(cache._cache[0].at(first).selected == current->endpoints.front(),
          "cached transport did not match the successful endpoint");
        std::vector<msg::endpoint> revised_endpoints{
          {msg::transport_type::rdma, "192.0.2.10", 9012}, current->endpoints.front()};
        bool reused = false;
        cache.create_connect(0u, first, revised_endpoints, [&](bool ok, msg::rpc_connection* result) {
            reused = ok && result == current_channel.get();
        });
        require(reused && cache._inflight_dials[0] == 0 &&
          cache._cache[0].at(first).endpoints == revised_endpoints,
          "updating the unused transport retired the selected channel or lost the new candidates");

        auto other = std::make_shared<connect_cache::pending_connection>();
        other->endpoints.push_back({msg::transport_type::tcp, "127.0.0.1", 9013});
        auto other_channel = std::make_shared<channel>();
        cache._pending[0][second] = other;
        cache._inflight_dials[0] = 1;
        cache.finish_dial(0, second, other, 0, true, other_channel);
        require(cache.get_connect(0, first) == current_channel && cache.get_connect(0, second) == other_channel,
          "remote shards on the same OSD did not retain independent channels");
        cache.retire_connect(0, second, previous_channel);
        require(cache.get_connect(0, second) == other_channel, "stale failure retired the replacement channel");
        cache.retire_connect(0, second, other_channel);
        require(cache.get_connect(0, first) == current_channel && !cache.get_connect(0, second),
          "retiring one remote shard changed another shard's connection");
        const connect_cache::connection_key tcp{first, msg::transport_type::tcp};
        const connect_cache::connection_key rdma{first, msg::transport_type::rdma};
        auto rdma_attempt = std::make_shared<connect_cache::pending_connection>();
        rdma_attempt->endpoints.push_back(revised_endpoints.front());
        bool shared = false;
        cache.create_connect(0u, tcp, current->endpoints, [&](bool ok, msg::rpc_connection* result) {
            shared = ok && result == current_channel.get();
        });
        require(shared && cache._inflight_dials[0] == 0, "explicit lookup dialed an already open endpoint");
        cache._pending[0][rdma] = rdma_attempt;
        cache._inflight_dials[0] = 1;
        cache.finish_dial(0, rdma, rdma_attempt, 0, true, previous_channel);
        require(cache.get_connect(0, tcp) == current_channel && cache.get_connect(0, rdma) == previous_channel,
          "TCP and RDMA did not retain independent connections to the same remote shard");
        cache.remove_connect(0, rdma, [](bool) {});
        require(cache.get_connect(0, tcp) == current_channel && !cache.get_connect(0, rdma),
          "retiring RDMA also retired TCP");
        cache.remove_connect(0, tcp, [](bool) {});
        require(!cache.get_connect(0, first) && !cache.get_connect(0, tcp),
          "retiring a shared connection left an alias published");

        const auto& endpoint = current->endpoints.front();
        connect_cache::dial_key physical{first, endpoint.transport, endpoint.address, endpoint.port};
        auto policy_attempt = std::make_shared<connect_cache::pending_connection>();
        policy_attempt->endpoints = current->endpoints;
        cache._pending[0][first] = policy_attempt;
        cache._backend_dials[0][physical].push_back({first, policy_attempt, 0});
        cache._inflight_dials[0] = 1;
        bool joined = false;
        cache.create_connect(0u, tcp, current->endpoints, [&](bool ok, msg::rpc_connection* result) {
            joined = ok && result == current_channel.get();
        });
        require(cache._inflight_dials[0] == 1 && cache._backend_dials[0].at(physical).size() == 2,
          "simultaneous policy and explicit requests did not share one backend dial");
        cache.finish_backend_dial(0, physical, true, current_channel);
        require(joined && cache.get_connect(0, first) == current_channel && cache._inflight_dials[0] == 0,
          "shared completion failed to publish both routes or release the dial slot");

        const connect_cache::remote_shard retiring_peer{11, 0};
        const connect_cache::connection_key retiring_tcp{retiring_peer, msg::transport_type::tcp};
        connect_cache::dial_key retiring_dial{retiring_peer, endpoint.transport, endpoint.address, endpoint.port};
        auto retiring_policy = std::make_shared<connect_cache::pending_connection>();
        auto retiring_pinned = std::make_shared<connect_cache::pending_connection>();
        retiring_policy->endpoints = current->endpoints;
        retiring_pinned->endpoints = current->endpoints;
        auto retiring_channel = std::make_shared<channel>();
        unsigned retired_notifications = 0;
        retiring_policy->listeners.push_back([&](bool ok, msg::rpc_connection* result) {
            require(ok && result == retiring_channel.get(), "shared dial did not publish its first route");
            cache.retire_connect(0, retiring_peer, retiring_channel);
            ++retired_notifications;
        });
        retiring_pinned->listeners.push_back([&](bool ok, msg::rpc_connection* result) {
            require(!ok && !result, "shared completion republished a channel retired by an earlier waiter");
            ++retired_notifications;
        });
        cache._pending[0][retiring_peer] = retiring_policy;
        cache._pending[0][retiring_tcp] = retiring_pinned;
        cache._backend_dials[0][retiring_dial] = {{retiring_peer, retiring_policy, 0}, {retiring_tcp, retiring_pinned, 0}};
        cache._inflight_dials[0] = 1;
        cache.finish_backend_dial(0, retiring_dial, true, retiring_channel);
        require(retired_notifications == 2 && !cache.get_connect(0, retiring_peer) &&
          !cache.get_connect(0, retiring_tcp) && cache._inflight_dials[0] == 0,
          "retired shared dial retained a route or backend slot");

        cache._pending[0][{8, 0}] = current;
        cache._inflight_dials[0] = 1;
        current->listeners.clear();
        current->listeners.push_back([&](bool ok, msg::rpc_connection*) {
            require(ok, "first waiter did not observe the published connection");
            cache.remove_connect(0, 8, [](bool) {});
        });
        current->listeners.push_back([&](bool ok, msg::rpc_connection* result) {
            require(!ok && !result, "second waiter received a retired connection");
            ++notifications;
        });
        cache.finish_dial(0, {8, 0}, current, 0, true, current_channel);
        require(notifications == 3 && !cache.contains(0, 8), "retired connection remained cached");

        cache._inflight_dials[0] = connect_cache::max_routes_per_shard;
        cache.create_connect(0, 9, "127.0.0.1", 9009, [&](bool ok, msg::rpc_connection* result) {
            require(!ok && !result, "a dial at the limit was not rejected");
            ++notifications;
        });
        require(notifications == 4 && !cache._pending[0].contains({9, 0}) &&
          cache._inflight_dials[0] == connect_cache::max_routes_per_shard,
          "dial rejection retained a waiter or consumed a slot");
        obsolete->listeners.clear();
        cache.finish_dial(0, {9, 0}, obsolete, 0, false, nullptr);
        require(cache._inflight_dials[0] == connect_cache::max_routes_per_shard - 1,
          "superseded failure did not release its slot");
        cache._stopping[0] = 1;
        cache._inflight_dials[0] = 0;
        cache.create_connect(0, 10, "127.0.0.1", 9010, [&](bool ok, msg::rpc_connection* result) {
            require(!ok && !result, "stopping shard accepted a new dial");
            ++notifications;
        });
        require(notifications == 5 && !cache._pending[0].contains({10, 0}) && cache._inflight_dials[0] == 0,
          "shutdown rejection retained a waiter or consumed a slot");
    }

    struct live_dial {
        core_sharded runtime{core_sharded::system::core_iterator{0}, 0, "dial-test"};
        boost::property_tree::ptree settings;
        connect_cache cache{runtime, settings};
        int listener{-1};
    };

    static void run_live_dial(void* arg) {
        auto& test = *static_cast<std::optional<live_dial>*>(arg);
        test.emplace();
        auto& fixture = *test;
        auto& cache = fixture.cache;
        fixture.settings.put("transport", "tcp");
        cache._shard_count = 1;
        cache._clients.push_back(std::make_unique<msg::rpc_client>("dial-test", spdk_get_thread(), fixture.settings, 0));
        cache._clients[0]->start();
        cache._cache.resize(1);
        cache._pending.resize(1);
        cache._advertised.resize(1);
        cache._backend_dials.resize(1);
        cache._inflight_dials.resize(1, connect_cache::max_routes_per_shard);
        cache._stopping.resize(1);
        fixture.listener = ::socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        socklen_t address_size = sizeof(address);
        require(fixture.listener >= 0 && ::bind(fixture.listener, reinterpret_cast<sockaddr*>(&address), address_size) == 0 &&
          ::listen(fixture.listener, 1) == 0 && ::getsockname(fixture.listener, reinterpret_cast<sockaddr*>(&address), &address_size) == 0,
          "failed to open loopback test listener");
        const auto port = ntohs(address.sin_port);
        bool rejected = false;
        cache.create_connect(0, 9, "127.0.0.1", port, [&](bool ok, msg::rpc_connection* channel) {
            require(!ok && !channel, "full dial budget unexpectedly admitted TCP");
            rejected = true;
        });
        require(rejected, "full dial budget did not notify inline");
        cache.finish_dial(0, {8, 0}, std::make_shared<connect_cache::pending_connection>(), 0, false, nullptr);
        cache.create_connect(0, 9, "127.0.0.1", port, [&fixture](bool ok, msg::rpc_connection* channel) {
            require(ok && channel, "released dial slot did not admit real TCP connect");
            require(fixture.cache._inflight_dials[0] == connect_cache::max_routes_per_shard - 1,
              "successful dial did not return its slot");
            fixture.cache._clients[0]->stop();
            ::close(fixture.listener);
            spdk_app_stop(0);
        });
    }
};

int main() {
    test_transport_policy();
    controlplane_test::run();
    connect_cache_test::run();
    if (const auto* mask = std::getenv("OMNISTORE_TEST_LIVE_DIAL_MASK")) {
        spdk_app_opts options{};
        spdk_app_opts_init(&options, sizeof(options));
        options.name = "dial-test";
        options.reactor_mask = mask;
        options.rpc_addr = nullptr;
        options.no_huge = true;
        options.no_pci = true;
        options.mem_size = 2048;
        std::optional<connect_cache_test::live_dial> fixture;
        const auto result = spdk_app_start(&options, connect_cache_test::run_live_dial, &fixture);
        fixture.reset();
        spdk_app_fini();
        return result;
    }
}
