# Transport 与 RPC

```text
transport/
├── rpc/   # Client、Server、Channel、Controller、连接缓存、外部 Buffer
├── tcp/   # TCP 连接、收发与分帧
└── rdma/  # RDMA 连接、注册内存、队列及兼容 WriteRing
```

OSD 组装每个 Shard 的 Client 和 Server，并注册 Protobuf Service。ControlPlane 将集群发布的 Endpoint 交给连接缓存。Raft 和 Immutable PG 从所属 Shard 获取 RPC Channel，并通过生成的 Stub 发请求。业务协议定义和构建目标位于 `proto/`。

## 公共 RPC 接口

- `msg::rpc_client` 根据配置选择后端，提供统一的连接、关闭及完成回调。
- `connect_cache::get_connect(shard, key)` 返回当前可用 Channel，缓存对已终止连接发起重连。
- `msg::rpc_server::start_shard()` 注册 Protobuf Service，关闭时先排空已分发的调用。
- `msg::rpc_controller` 提供失败状态、可选优先级和外部 Buffer。

```cpp
auto channel = connections.get_connect(shard, endpoint_key);
if (!channel) return peer_unavailable;
auto& controller = operation.controller;
if (!controller.attach_request_bytes(operation.request, field_number, payload, length)) {
    return invalid_payload;
}
GeneratedService_Stub stub(channel.get());
stub.SomeMethod(&controller, &operation.request, &operation.response, operation.done);
```

请求和响应可各附加一个空的、单值 Protobuf bytes 字段。Buffer 由 `shared_ptr<const char>` 保有，字段按原有编号和编码上网。如果附加失败，调用方可回退到原字段赋值。请求、响应、Controller 和 Closure 由调用方保留至 RPC 完成。

| 路径 | 实现 |
|---|---|
| TCP 小请求 | Protobuf 直接编码到最终帧。 |
| TCP 外部请求 Buffer | `sendmsg` 发送帧前缀和共享 Buffer，处理部分发送。 |
| TCP 响应 | 原生 Protobuf 编码器生成分段输出并保留可直接引用的不可变 bytes。 |
| RDMA 小消息 | 元数据和消息能放入一个元数据池元素时使用 SEND/RECV，阈值由元素容量、协议头和编码大小决定。 |
| RDMA 大消息 | SEND 交换注册块描述符，对端执行 RDMA READ。Protobuf 跨注册块编码和解析，去掉整条消息的中间拼接 Buffer。 |

TCP 队列持有外部 Buffer，直到发送完成或队列丢弃。RDMA 请求和响应由任务保有。发生在途超时或必须关闭连接时，先销毁 QP，再回收注册块与完成失败回调。WriteRing 保留现有线上格式，DataPlane 适配协议，Transport 管理 MR、Slot 和 Lease。Lease 绑定实际连接与保护域，新连接不能提交旧连接的 Slot，过期或断开的队列由 Poller 回收。

网络搬运、RPC 完成和业务持久化分别完成。连接重建不自动重放执行状态未知的 RPC。未来评估 Mooncake Transfer Engine 时，替换边界是 RPC 内部的注册 Buffer 搬运、能力协商与完成通知，业务 Stub 和 Handler 继续使用当前接口。

RDMA RPC 的配置示例和参数说明如下。

## 模块配置

*RPC* 没有单独的配置文件，而是作为一个单独的 *json* 块嵌入到其他应用的配置文件中，一般内容如下：

```json
{
    // 其他配置内容
    "rdma_device_name": "mlx5_0",
    "rdma_device_port": 1,
    "rdma_gid_index": 2,
    "msg_server_listen_backlog" : 1024,
    "msg_server_poll_cq_batch_size": 32,
    "msg_server_metadata_memory_pool_capacity": 16384,
    "msg_server_metadata_memory_pool_element_size": 1024,
    "msg_server_data_memory_pool_capacity": 16384,
    "msg_server_data_memory_pool_element_size": 8192,
    "msg_server_per_post_recv_num": 512,
    "msg_server_rpc_timeout_us": 1000000,
    "msg_server_slow_method_us": 100000,
    "msg_client_poll_cq_batch_size": 32,
    "msg_client_metadata_memory_pool_capacity": 16384,
    "msg_client_metadata_memory_pool_element_size": 1024,
    "msg_client_data_memory_pool_capacity": 16384,
    "msg_client_data_memory_pool_element_size": 8192,
    "msg_client_per_post_recv_num": 512,
    "msg_client_rpc_timeout_us": 1000000,
    "msg_client_rpc_batch_size": 1024,
    "msg_client_connect_max_retry": 30,
    "msg_client_connect_retry_interval_us": 1000000,
    "msg_client_slow_rpc_warn_us": 100000,
    "msg_rdma_resolve_timeout_us": 2000,
    "msg_rdma_poll_cm_event_timeout_us": 1000000,
    "msg_rdma_max_send_wr": 4096,
    "msg_rdma_max_send_sge": 128,
    "msg_rdma_max_recv_wr": 8192,
    "msg_rdma_max_recv_sge": 1,
    "msg_rdma_max_inline_data": 16,
    "msg_rdma_cq_num_entries": 1024,
    "msg_rdma_qp_sig_all": false
}
```

- *poll_cq_batch_size*  
    用于指定函数 [`ibv_poll_cq()`](https://man7.org/linux/man-pages/man3/ibv_poll_cq.3.html) 一次 *poll CQE* 的数量  
- *metadata_memory_pool_capacity*  
    指定 *RPC* 层用于传递元信息的内存池大小  
- *metadata_memory_pool_element_size_byte*  
    指定元信息内存池中内存块的大小，该内存块用于 *RDMA Send* 发送消息  
- *data_memory_pool_capacity*  
    指定 *RPC* 层用于传递 *RPC* 请求数据的内存池大小  
- *data_memory_pool_element_size_byte*  
    指定数据内存池中内存块的大小，该内存块用于 *RDMA Read* 发送消息  
- *per_post_recv_num*  
    每个连接建立时，均会预先通过 [`ibv_post_recv()`](https://man7.org/linux/man-pages/man3/ibv_post_recv.3.html) *post* *per_post_recv_num* 个 *Recvive WR*  
- *rpc_timeout_us*  
    一次 *RPC* 请求的超时时间  
- *rpc_batch_size*  
    用于限制客户端同时最多发送的 *RPC* 请求数量  
- *listen_backlog*  
    该字段用于配置 [`rdma_listen()` 函数的 `backlog` 参数](https://man7.org/linux/man-pages/man3/rdma_listen.3.html#ARGUMENTS)  
- *resolve_timeout_us*  
    指定 [`rdma_resolve_addr()`](https://man7.org/linux/man-pages/man3/rdma_resolve_addr.3.html) 和 [`rdma_resolve_route()`](https://man7.org/linux/man-pages/man3/rdma_resolve_route.3.html) 的超时时间  
- *poll_cm_event_timeout_us*  
    指定 *poll rdma cm* 事件的超时时间  
- *max_send_wr & max_send_sge & max_recv_wr & max_recv_sge & max_inline_data*  
    [`ibv_create_qp()`](https://man7.org/linux/man-pages/man3/ibv_create_qp.3.html) 的相关参数  
- *cq_num_entries*  
    [`ibv_create_cq()`](https://man7.org/linux/man-pages/man3/ibv_create_cq.3.html) 的 `cqe` 参数  
- *qp_sig_all*  
    配置 *RDMA Send WR* 是否产生 *CQE*
- *rdma_device_name*  
    指定了 *RDMA* 网卡的设备名，如果是空字符串或者未指定，则默认使用网卡列表中第一个 *active* 的。可以参考 [`show_gids`](https://enterprise-support.nvidia.com/s/article/understanding-show-gids-script) 命令配置  
- *rdma_device_port*  
    指定网卡端口名，可以参考 [`show_gids`](https://enterprise-support.nvidia.com/s/article/understanding-show-gids-script) 命令配置  
- *rdma_gid_index*  
    指定 *gid* 索引，可以参考 [`show_gids`](https://enterprise-support.nvidia.com/s/article/understanding-show-gids-script) 命令配置  
- *connect_max_retry*  
    指定 *RPC* 重连最大尝试次数  
- *connect_retry_interval_us*  
    指定每次重连的时间间隔
