// SPDX-License-Identifier: MulanPSL-2.0
#include "service/controlplane/controlplane.h"

#include <cstdlib>
#include <iostream>

namespace {
void require(bool valid, const char* reason) {
    if (valid) return;
    std::cerr << reason << '\n';
    std::exit(EXIT_FAILURE);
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

int main() { controlplane_test::run(); }
