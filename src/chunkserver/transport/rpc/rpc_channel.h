/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
#pragma once

#include <google/protobuf/service.h>

namespace msg {

// Transport-neutral RPC channel used by the OSD and Raft layers.  Concrete
// transports (RDMA and TCP) keep their own connection implementation while
// the generated protobuf stubs only depend on RpcChannel.
// Call on the owning transport thread unless the client provides a routed
// submission method. Keep the controller, messages and borrowed payload live
// until done. Completion may run inline for immediate rejection. After an
// in-flight timeout, the remote outcome is unknown.
class rpc_connection : public ::google::protobuf::RpcChannel {
public:
    ~rpc_connection() override = default;

    // The upper layers use this to discard a cached connection without
    // knowing which concrete transport owns it.
    virtual bool is_terminated() const noexcept { return false; }
};

} // namespace msg
