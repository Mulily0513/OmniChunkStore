#include "service/dataplane/dataplane.h"
#include "pg/manager.h"
#include "error.h"
#include "transport/rpc/server.h"

void dataplane::process_acquire_write_ring(
  google::protobuf::RpcController* controller,
  const osd::acquire_write_ring_request* request,
  osd::acquire_write_ring_response* response,
  google::protobuf::Closure* done) {
    auto slot_count = request->slot_count() == 0 ? 16 : request->slot_count();
    auto slot_size = request->slot_size() == 0 ? 256 * 1024 : request->slot_size();
    auto lease_us = request->lease_us() == 0 ? 30ULL * 1000ULL * 1000ULL : request->lease_us();
    uint64_t id{};
    std::vector<msg::rpc_server::remote_slot> slots;
    const auto rc = _server.acquire_write_ring(controller, slot_count, slot_size, lease_us, id, slots);
    if (rc != 0) {
        response->set_state(rc);
        done->Run();
        return;
    }

    response->set_state(err::E_SUCCESS);
    response->set_queue_id(id);
    response->set_lease_us(lease_us);
    for (uint32_t i = 0; i < slots.size(); ++i) {
        auto* slot = response->add_slots();
        slot->set_slot_index(i);
        slot->set_remote_addr(slots[i].address);
        slot->set_remote_key(slots[i].key);
        slot->set_slot_size(slots[i].capacity);
    }
    done->Run();
}

void dataplane::process_commit_ring_write(
  google::protobuf::RpcController* controller,
  const osd::commit_ring_write_request* request,
  osd::write_reply* response,
  google::protobuf::Closure* done) {
    auto write_req = std::make_unique<osd::write_request>();
    const auto rc = _server.parse_write_ring(
      controller, request->queue_id(), request->slot_index(), request->serialized_size(), *write_req);
    if (rc != 0) {
        response->set_state(rc);
        done->Run();
        return;
    }

    _pm->process(std::move(write_req), response, done);
}
