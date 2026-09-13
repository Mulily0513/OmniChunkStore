# Transport and RPC

该目录集中放置 ChunkServer 数据面通信实现：

```text
transport/
├── tcp/        # TCP RPC client/server 和消息分帧
├── rdma/       # RDMA client/server 和内存传输
├── rpc/        # TCP/RDMA 共用的 RPC 抽象
├── protocol/   # ChunkServer 内部 PG/Raft 和节点管理协议定义
└── generated/  # C++ Protobuf 生成的 .pb.cc/.pb.h 文件
    ├── monitor/ # Monitor 公共控制面协议
    ├── public/  # 对外共享的数据面协议
    └── internal/ # ChunkServer 内部协议
```

对外共享的控制面和数据面协议定义统一放在仓库根目录的 `proto/`；本目录的
`protocol/` 只保留 ChunkServer 内部使用的协议。C++ 生成代码统一输出到
`generated/` 下按协议边界分组，由 `tools/protocol-gen/build.sh` 生成，不手工编辑。

运行时公共头文件位于同级的 `../runtime/`，TCP、RDMA 和 RPC
实现直接按本目录的模块组织；外部上层通过 Go SDK 或协议接口访问，
不与 ChunkServer 内部实现混用。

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
