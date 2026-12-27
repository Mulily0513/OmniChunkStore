// SPDX-License-Identifier: MulanPSL-2.0
#include "service/controlplane/controlplane.h"
#include "service/controlplane/pg_lifecycle.h"
#include "service/dataplane/dataplane.h"
#include "transport/rpc/server.h"

#include <spdk/event.h>
#include <boost/property_tree/ptree.hpp>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <thread>

namespace {
void require(bool valid, const char* reason) {
    if (valid) return;
    std::cerr << reason << '\n';
    std::exit(EXIT_FAILURE);
}

void test_repair_interval() {
    boost::property_tree::ptree settings;
    constexpr auto key = "immutable_repair_interval_ms";
    require(pg_lifecycle::read_repair_interval_ms(settings) == 100, "changed default repair start budget");
    for (const auto interval : {10, 250, 10000}) {
        settings.put(key, interval);
        require(pg_lifecycle::read_repair_interval_ms(settings) == static_cast<uint32_t>(interval),
                "valid repair interval rejected");
    }
    for (const auto* invalid : {"-1", "0", "9", "10001", "broken"}) {
        settings.put(key, invalid);
        bool rejected = false;
        try { pg_lifecycle::read_repair_interval_ms(settings); }
        catch (const std::exception&) { rejected = true; }
        require(rejected, "invalid repair interval could disable or overload repair");
    }
}

void test_dataplane_dispatch() {
    struct completion final : google::protobuf::Closure {
        unsigned calls{};
        void Run() override { ++calls; }
    } done;

    msg::rpc_server listener;
    dataplane service(nullptr, listener);
    const auto services = service.services();
    require(services[1]->GetDescriptor()->FindMethodByName("lookup_leader") != nullptr,
      "DataPlane does not expose Shard-local leader lookup");
    auto* methods = services[2];
    require(methods->GetDescriptor()->FindMethodByName("process_create_pg") == nullptr,
      "DataPlane exposes a management operation");
    const auto* rpc = methods->GetDescriptor()->FindMethodByName("process_rpc_bench");
    require(rpc != nullptr, "benchmark RPC is not exposed by DataPlane");
    osd::bench_request request;
    osd::bench_response response;
    request.set_req("request");
    methods->CallMethod(rpc, nullptr, &request, &response, &done);
    require(done.calls == 1 && response.resp() == request.req(), "DataPlane dispatch lost completion or response");

    osd::acquire_write_ring_request ring;
    osd::acquire_write_ring_response rejected;
    service.process_acquire_write_ring(nullptr, &ring, &rejected, &done);
    require(done.calls == 2 && rejected.state() == -EINVAL,
      "DataPlane did not return the error from an unavailable write ring");
}


}

struct controlplane_test {
    static void test_management_fence() {
        char directory[] = "/tmp/omnistore-management-fence-XXXXXX";
        require(::mkdtemp(directory) != nullptr, "cannot create temporary OSD state directory");
        const auto path = std::string(directory) + "/fence";
        auto prepare = [&](controlplane& control, const char* startup) {
            control._management_fence_path = path;
            control._inventory.set_uuid("disk");
            control._inventory.set_startup_id(startup);
        };
        auto await = [](controlplane& control, auto invoke) {
            std::optional<grpc::Status> result;
            invoke([&result](grpc::Status status) { result = std::move(status); });
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (!result && std::chrono::steady_clock::now() < deadline) {
                control.poll();
                if (!result) std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            require(result.has_value(), "asynchronous management operation did not complete");
            return *result;
        };
        msg::OSDControlFence request;
        auto fence = [&](controlplane& control, int id) {
            return await(control, [&](auto done) { control.accept_management_fence(request, id, std::move(done)); });
        };
        request.set_osd_uuid("disk");
        request.set_startup_id("first");
        request.set_leader_revision(10);
        {
            auto owner = std::make_shared<controlplane>();
            auto& control = *owner;
            prepare(control, "first");
            auto persisted = await(control, [&](auto done) {
                control.accept_management_fence(request, 0, std::move(done));
                require(control._management_fence_pending && !control._management_leader_revision,
                        "fence was accepted before owner received persistence completion");
                control.accept_management_fence(request, 0, [](grpc::Status status) {
                    require(status.error_code() == grpc::StatusCode::RESOURCE_EXHAUSTED,
                            "second request bypassed in-flight fence");
                });
            });
            require(persisted.ok(), "initial leader rejected");
            require(fence(control, 0).ok(), "same leader replay rejected");
            require(!fence(control, 1).ok(), "conflicting OSD ID accepted");
        }
        auto reopened = std::make_shared<controlplane>();
        auto& restarted = *reopened;
        prepare(restarted, "second");
        require(!fence(restarted, 0).ok(), "previous incarnation accepted");
        request.set_startup_id("second");
        request.set_leader_revision(9);
        require(!fence(restarted, 0).ok(), "older leader accepted after restart");
        request.set_leader_revision(11);
        int starts = 0;
        restarted._apply_config = [](const auto&, auto&) { return 0; };
        restarted._start_assigned_osd = [&starts](int id) {
            require(id == 0, "unexpected assigned identity");
            ++starts;
        };
        msg::InitializeOSDRequest initialize;
        *initialize.mutable_fence() = request;
        initialize.mutable_config()->set_revision(42);
        msg::OSDControlAck ack;
        auto apply = [&](int expected_starts) {
            return await(restarted, [&](auto done) {
                restarted.initialize_management(initialize, ack, [&, expected_starts, done = std::move(done)](grpc::Status status) {
                    require(starts == expected_starts, "OSD started before the initialization response");
                    done(std::move(status));
                });
            });
        };
        require(apply(0).ok(), "newer leader rejected");
        restarted.poll();
        require(ack.accepted_revision() == 42 && starts == 1, "initialization did not apply configuration");
        require(apply(1).ok() && starts == 1,
          "initialization replay started another OSD");
        {
            std::ofstream record(path, std::ios::trunc);
            record << "invalid fence";
        }
        auto corrupt = std::make_shared<controlplane>();
        auto& corrupted = *corrupt;
        prepare(corrupted, "third");
        request.set_startup_id("third");
        request.set_leader_revision(12);
        require(fence(corrupted, 0).error_code() == grpc::StatusCode::DATA_LOSS,
          "corrupted fence was overwritten");
        auto missing = std::make_shared<controlplane>();
        prepare(*missing, "third");
        missing->_management_fence_path = std::string(directory) + "/missing/fence";
        require(fence(*missing, 0).error_code() == grpc::StatusCode::UNAVAILABLE &&
                !missing->_management_leader_revision, "failed write accepted a management term");
        std::filesystem::remove_all(directory);
    }

    static void test_management_observation_pages() {
        auto control = std::make_shared<controlplane>();
        control->_observed_pgs[{2, 3}].leader = pg_leader_elected{1, 2, 3, {1, 2}, {}, 8, 0};
        control->_observed_pgs[{2, 4}].local = pg::pg_info_type{4, 12, true, {1, 2, 3}, 1, true};
        msg::OSDStatusRequest request;
        request.set_page_size(1);
        msg::OSDStatusReply first;
        require(control->get_management_status(request, first).ok() && first.pgs_size() == 1 &&
          first.pgs(0).pg_id() == 3 && !first.next_cursor().empty(), "invalid first PG observation page");
        request.set_cursor(first.next_cursor());
        request.set_observation_generation(first.observation_generation());
        msg::OSDStatusReply last;
        require(control->get_management_status(request, last).ok() && last.pgs_size() == 1 &&
          last.pgs(0).pg_id() == 4 && last.next_cursor().empty() && last.pgs(0).mode() == msg::IMMUTABLE &&
          last.pgs(0).state() == msg::OSD_PG_ACTIVE && last.pgs(0).shard_id() == 1 &&
          last.pgs(0).members_size() == 3 && last.pgs(0).leader_id() == -1 && last.pgs(0).applied_revision() == 12,
          "immutable PG missing or incorrect on the last page");
        control->events()->immutable_frozen(2, 4, 1);
        msg::OSDStatusReply stale;
        require(control->get_management_status(request, stale).error_code() == grpc::StatusCode::ABORTED,
          "stale observation cursor survived a PG state change");
        request.clear_cursor();
        request.set_page_size(2);
        msg::OSDStatusReply frozen;
        require(control->get_management_status(request, frozen).ok() && frozen.pgs_size() == 2 &&
          frozen.pgs(1).state() == msg::OSD_PG_FROZEN && !frozen.pgs(1).sealed_placement_epoch() &&
          !frozen.pgs(1).retired_placement_epoch(),
          "generic freeze was not isolated from durable seal evidence");
        control->_observed_pgs.at({2, 4}).sealed_epoch = 1;
        msg::OSDStatusReply sealed;
        require(control->get_management_status(request, sealed).ok() && sealed.pgs_size() == 2 &&
          sealed.pgs(1).sealed_placement_epoch() == 1 && sealed.pgs(1).members_size() == 3 &&
          !sealed.pgs(1).retired_placement_epoch(),
          "durable seal missing from the source observation");
        control->_pools[2];
        control->_pools[3];
        auto events = control->events();
        control->_observed_pgs.at({2, 4}).retired_epoch = 1;
        events->target_completed({2, 4, 1, 2, {4, 1, 2}});
        events->target_completed({3, 0, 2, 2, {4, 1, 2}});
        require(!control->_observed_pgs.at({3, 0}).local, "target completion entered the serving registry");
        request.set_page_size(3);
        msg::OSDStatusReply completed;
        require(control->get_management_status(request, completed).ok() && completed.pgs_size() == 3,
          "missing retained or target-only completion observation");
        const auto& retained = completed.pgs(1);
        const auto& target = completed.pgs(2);
        require(retained.state() == msg::OSD_PG_FROZEN && retained.sealed_placement_epoch() == 1 &&
          retained.retired_placement_epoch() == 1 &&
          retained.members(0) == 1 && retained.immutable_target_completion().members(0) == 4,
          "retained target completion must not replace the source seal or member order");
        require(target.state() == msg::OSD_PG_RECOVERED && target.mode() == msg::IMMUTABLE &&
          target.shard_id() == 2 && !target.sealed_placement_epoch() && target.members().empty() &&
          target.immutable_target_completion().epoch() == 2 && target.immutable_target_completion().members(2) == 2,
          "target-only completion must not be reported as active or sealed");
        const auto generation = completed.observation_generation();
        events->target_completed({2, 4, 1, 2, {4, 1, 2}});
        require(control->_observation_generation == generation, "duplicate completion invalidated the observation page");
    }

    static void test_stalled_shard_observation() {
        using namespace std::chrono;
        controlplane control;
        control._booted = true;
        const auto now = duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
        auto healthy = std::make_shared<controlplane::shard_observation>();
        healthy->progress = 9;
        healthy->last_progress_ms = now;
        healthy->client_io.read_ios = 6;
        auto stalled = std::make_shared<controlplane::shard_observation>();
        stalled->progress = 4;
        stalled->last_progress_ms = now - 4000;
        stalled->outstanding = true;
        stalled->client_io.read_ios = 3;
        control._management_shards = {healthy, stalled};

        const msg::OSDStatusRequest request;
        msg::OSDStatusReply degraded;
        require(control.get_management_status(request, degraded).ok() && degraded.shards_size() == 2 &&
          !degraded.ready() && degraded.shards(0).ready() && degraded.shards(0).progress() == 9 &&
          !degraded.shards(1).ready() && degraded.shards(1).progress() == 4 && !degraded.has_cumulative_io(),
          "a stalled shard hid healthy shard progress or was reported as ready");

        stalled->last_progress_ms = now;
        stalled->progress++;
        stalled->outstanding = false;
        msg::OSDStatusReply recovered;
        require(control.get_management_status(request, recovered).ok() && recovered.ready() &&
          recovered.shards_size() == 2 && recovered.shards(1).ready() && recovered.shards(1).progress() == 5 &&
          recovered.has_cumulative_io() && recovered.cumulative_io().read_ios() == 9,
          "OSD readiness or cumulative I/O did not recover with the stalled shard");
    }

    static void test_membership_acknowledgement() {
        auto control = std::make_shared<controlplane>();
        int acknowledgements = 0;
        control->notify_membership({0, 2, 3, {1, 2}, 7, 0}, [&](bool ok) {
            require(ok, "durably confirmed membership was rejected");
            ++acknowledgements;
        });
        msg::OSDStatusRequest status;
        status.set_page_size(1);
        msg::OSDStatusReply observed;
        require(control->get_management_status(status, observed).ok() && observed.pgs_size() == 1 &&
            observed.pgs(0).committed_membership_index() == 7 &&
            observed.pgs(0).committed_members_size() == 2 && acknowledgements == 0,
            "reading a membership proof completed the operation");
        msg::GetPgMapResponse map;
        auto* pg = (*map.mutable_pgs())[2].add_pi();
        pg->set_pgid(3);
        pg->set_confirmed_membership_index(6);
        pg->add_osdid(2);
        pg->add_osdid(1);
        control->acknowledge_membership(map);
        require(acknowledgements == 0, "stale configuration acknowledged");
        pg->set_confirmed_membership_index(7);
        pg->set_osdid(0, 4);
        control->acknowledge_membership(map);
        require(acknowledgements == 0, "wrong configuration acknowledged");
        pg->set_osdid(0, 2);
        control->acknowledge_membership(map);
        control->acknowledge_membership(map);
        require(acknowledgements == 1, "durable proof was not acknowledged exactly once");
    }

    static void run() {
        test_management_fence();
        test_management_observation_pages();
        test_stalled_shard_observation();
        test_membership_acknowledgement();
        {
            controlplane placement;
            placement._id = 7;
            msg::GetPgMapResponse map;
            (*map.mutable_errorcode())[1] = msg::GetPgMapErrorCode::pgMapGetOk;
            (*map.mutable_poolid_pgmapversion())[1] = 1;
            auto* pg = (*map.mutable_pgs())[1].add_pi();
            pg->set_mode(msg::IMMUTABLE);
            pg->add_osdid(1);
            pg->add_osdid(2);
            pg->add_osdid(3);
            pg->add_newosdid(7);
            placement.process_pg_map(map);
            require(placement._pools.at(1).applied == -1, "immutable pending members acknowledged without the remap bit");
            pg->clear_newosdid();
            pg->set_confirmed_membership_index(2);
            placement.process_pg_map(map);
            require(placement._pools.at(1).applied == -1, "immutable Raft membership proof acknowledged");
            pg->clear_confirmed_membership_index();
            pg->set_placement_epoch(0);
            placement.process_pg_map(map);
            require(placement._pools.at(1).applied == -1, "immutable map accepted a missing epoch");
            pg->set_placement_epoch(1);
            placement.process_pg_map(map);
            require(placement._pools.at(1).applied == 1, "valid fixed map not applied after rejecting remap");
            {
                controlplane unrelated;
                unrelated._id = 7;
                pg->set_placement_epoch(2);
                unrelated.process_pg_map(map);
                require(unrelated._pools.at(1).applied == 1 && unrelated._observed_pgs.empty() && unrelated._creating.empty(),
                        "unrelated OSD must accept a migrated map without creating a replica");
                pg->set_placement_epoch(1);
            }
            (*map.mutable_poolid_pgmapversion())[1] = 2;
            placement._id = 2;
            pg->set_seal_source(true);
            placement.process_pg_map(map);
            require(placement._pools.at(1).applied == 1 && placement._pools.at(1).failed &&
                    placement._observed_pgs.empty() && placement._creating.empty(),
                    "missing seal source was created or treated as durably sealed");
            placement._id = 7;
            pg->set_seal_source(false);
            auto* work = pg->mutable_migration_work();
            work->set_target_epoch(2);
            work->add_target_members(7);
            work->add_target_members(2);
            work->add_target_members(3);
            work->set_permit(std::string(31, 'p'));
            placement.process_pg_map(map);
            require(placement._pools.at(1).applied == 1 && placement._pools.at(1).failed &&
                    placement._observed_pgs.empty() && placement._creating.empty(),
                    "target-only work with a malformed permit was acknowledged or exposed");
            work->set_permit(std::string(32, 'p'));
            work->set_retire_source(true);
            placement.process_pg_map(map);
            require(placement._pools.at(1).applied == 1 && placement._pools.at(1).failed &&
                    placement._observed_pgs.empty(), "target-only OSD accepted a source retirement instruction");
        }
            controlplane control;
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

        bool started = false;
        control._start_assigned_osd = [&](int) { started = true; };
        control.quiesce();
        require(control.poll() == SPDK_POLLER_IDLE && !started,
                "quiesce allowed an assigned OSD to start");
        control._pg_operations = 1;
        bool stopped = false;
        control.stop([&] { stopped = true; });
        require(control.poll() == SPDK_POLLER_IDLE && !stopped && control._on_stop,
                "ControlPlane tore down before in-flight PG work drained");
    }
};

int main() {
    test_repair_interval();
    test_dataplane_dispatch();
    controlplane_test::run();
}
