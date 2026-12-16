// SPDX-License-Identifier: MulanPSL-2.0
#include "service/controlplane/controlplane.h"
#include "service/dataplane/dataplane.h"
#include "transport/rpc/server.h"

#include <spdk/event.h>

#include <cstdlib>
#include <iostream>

namespace {
void require(bool valid, const char* reason) {
    if (valid) return;
    std::cerr << reason << '\n';
    std::exit(EXIT_FAILURE);
}

void test_dataplane_dispatch() {
    struct completion final : google::protobuf::Closure {
        unsigned calls{};
        void Run() override { ++calls; }
    } done;

    msg::rpc_server listener;
    dataplane service(nullptr, {}, listener);
    const auto services = service.services();
    auto* methods = services[2];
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
    static void run() {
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

        control._booted = true;
        control.quiesce();
        require(control.poll() == SPDK_POLLER_IDLE && !control._map_requested,
                "quiesce allowed another ClusterMap request");
        control._pg_operations = 1;
        bool stopped = false;
        control.stop([&] { stopped = true; });
        require(control.poll() == SPDK_POLLER_IDLE && !stopped && control._on_stop,
                "ControlPlane tore down before in-flight PG work drained");
    }
};

int main() {
    test_dataplane_dispatch();
    controlplane_test::run();
}
