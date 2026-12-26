#include "pg.h"
#include "transport/rpc/connect_cache.h"
#include "transport/rpc/rpc_controller.h"
#include <algorithm>

namespace immutable {
namespace {
using request = osd::native_chunk_request;

struct repair_rpc : google::protobuf::Closure {
    repair_rpc(std::shared_ptr<google::protobuf::RpcChannel> channel, request input, completion complete)
      : channel(std::move(channel)), input(std::move(input)), complete(std::move(complete)) {}

    void start() {
        osd::rpc_service_osd_Stub service(channel.get());
        service.process_native_chunk(&controller, &input, &output, this);
    }

    void Run() override {
        std::unique_ptr<repair_rpc> hold(this);
        complete(controller.Failed() ? -EIO : output.state());
    }

    std::shared_ptr<google::protobuf::RpcChannel> channel;
    request input;
    completion complete;
    msg::rpc_controller controller;
    osd::native_chunk_reply output;
};
}

bool pg::repair_step(connect_cache& cache, uint64_t pool, uint64_t pg_id, completion done) {
    if (_repair_active) return false;
    const auto candidate = next_repair_candidate(_repair_after);
    if (!candidate) {
        _repair_after = 0;
        _repair_candidate = 0;
        _repair_member = 0;
        return false;
    }
    if (_repair_candidate != *candidate) {
        _repair_candidate = *candidate;
        _repair_member = 0;
    }
    while (_repair_member < members().size()) {
        const int peer = members()[_repair_member++];
        if (peer == _node) continue;
        if (auto channel = cache.get_connect(_shard, peer)) {
            repair_peer(std::move(channel), pool, pg_id, *candidate, peer, std::move(done));
            return true;
        }
    }
    _repair_after = *candidate;
    _repair_member = 0;
    return false;
}

void pg::repair_peer(std::shared_ptr<google::protobuf::RpcChannel> channel, uint64_t pool, uint64_t pg_id,
                     ChunkID id, int peer, completion done) {
    if (_frozen || _repair_active) return done(-EAGAIN);
    if (!channel || peer == _node || !quorum() || std::find(members().begin(), members().end(), peer) == members().end())
        return done(-EINVAL);
    if (!_committed.contains(id)) return done(-ENOENT);

    _repair_active = true;
    auto finish = [self = shared_from_this(), done = std::move(done)](int rc) {
        self->_repair_active = false;
        done(rc);
        self->finish_stop();
    };
    request probe;
    probe.set_operation(request::STAT);
    probe.set_pool_id(pool);
    probe.set_pg_id(pg_id);
    probe.set_epoch(_config.epoch());
    probe.set_chunk_id(id);
    probe.set_target_osd(peer);
    auto* stat = new repair_rpc(channel, probe,
      [self = shared_from_this(), channel, probe, finish = std::move(finish)](int rc) mutable {
          if (rc != -ENOENT) return finish(rc);
          self->read_repair_source(probe.chunk_id(),
            [self, channel, probe, finish = std::move(finish)](int result, osd::immutable_record value, dma_buffer payload) mutable {
                if (result) return finish(result);
                if (self->_frozen || !self->_committed.contains(probe.chunk_id())) return finish(-EAGAIN);
                probe.set_operation(request::REPAIR);
                probe.set_length(value.size());
                probe.set_crc32c_le(std::move(*value.mutable_crc32c_le()));
                probe.mutable_prepared_osds()->Swap(value.mutable_prepared_osds());
                auto rpc = std::make_unique<repair_rpc>(channel, std::move(probe), std::move(finish));
                if (value.size()) {
                    auto bytes = msg::rpc_payload::from_dma(request::kDataFieldNumber, std::move(payload), 0, value.size());
                    if (!bytes || !rpc->controller.attach_payload(msg::rpc_controller::direction::request,
                                                                  rpc->input, std::move(*bytes)))
                        return rpc->complete(-EIO);
                }
                rpc.release()->start();
            });
      });
    stat->start();
}
}
