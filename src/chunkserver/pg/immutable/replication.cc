// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "pg.h"
#include "transport/rpc/connect_cache.h"
#include "transport/rpc/rpc_controller.h"
#include "runtime/core_sharded.h"

namespace immutable {
namespace {
struct rpc_call {
    msg::rpc_controller controller;
    osd::write_reply response;
    std::shared_ptr<osd::immutable_replica_request> request;
    std::shared_ptr<msg::rpc_connection> connection;
    uint32_t shard;
    completion done;
    void complete() {
        int rc = controller.Failed() ? -EAGAIN : response.state();
        auto callback = std::move(done);
        core_sharded::get_core_sharded().invoke_on(shard,
          [this, callback = std::move(callback), rc]() { callback(rc); delete this; });
    }
};
}
void pg::send(int node, std::shared_ptr<osd::immutable_replica_request> op, completion done) {
    if (node == _node) { replica(op.get(), [op, done = std::move(done)](int rc) { done(rc); }); return; }
    auto connection = _connections->get_connect(_shard, node);
    if (!connection) { done(-EAGAIN); return; }
    auto* call = new rpc_call{{}, {}, std::move(op), std::move(connection), _shard, std::move(done)};
    osd::internal_rpc_service_osd_Stub stub(call->connection.get());
    stub.process_immutable_replica(&call->controller, call->request.get(), &call->response,
        google::protobuf::NewCallback(call, &rpc_call::complete));
}
}
