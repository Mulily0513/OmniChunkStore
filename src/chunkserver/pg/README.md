# PG 模块

```text
OSD → Service → PG Manager → Mutable PG → RaftGroup / StateMachine / DiskLog
                           → Immutable PG → Replication / ObjectStore
Mutable PG / Immutable PG → Transport / LocalStore → Runtime
```

```text
pg/
├── manager.h / manager.cc
├── types.h / events.h
├── blob_types.h / blob_recovery.h
├── mutable/
│   ├── pg.h / pg.cc
│   ├── runtime.h / runtime.cc
│   ├── chunk_state_machine.h / chunk_state_machine.cc
│   └── raftgroup/
└── immutable/
    ├── pg.h / pg.cc
    ├── replication.cc
    └── recovery.cc
```

## 公共接口和资源归属

PG Manager 通过 `start`、`recover`、`stop` 协调生命周期，通过 `create_partition`、`active_partition`、`delete_partition` 管理本地实例。成员变更与端点更新通过 `change_pg_membership` 和 `refresh_pg_peer_endpoints` 进入 PG。请求由 `process`、`stat`、`list` 和 `locate_leader` 路由。Monitor 事件由调用方注入。

每个 Shard 有一个按 `(pool_id, pg_id)` 索引的注册表，持有 Mutable 或 Immutable PG。跨线程路由索引按桶发布不可变快照，创建和删除先占用路由，数据请求只读取可用路由。收到分发后，所属 Shard 核对注册状态和内存中的实例代际。排队期间发生删除与同名重建时，旧请求不会落到新实例。

Mutable PG 持有 Raft、StateMachine 和所属 Shard 的连接缓存引用。DiskLog 由 Raft 持有。Mutable Runtime 创建和恢复资源，并保留 RaftGroup 的 Shard 级执行索引、批量 Heartbeat、Poller 和共享客户端。Immutable PG 持有 ObjectStore 和固定成员复制状态。两者共享实例管理、关闭、Stat 和 List 语义，写入和成员变更继续遵循各自原有规则。

## 请求和生命周期

- Client RPC 经 Transport 和 DataPlane 进入 PG Manager，在所属 Shard 由目标实例执行。WriteRing 继续由 Transport 持有。
- AppendEntries、Vote、SnapshotCheck、InstallSnapshot、TimeoutNow 和 Heartbeat 由 DataPlane 注册的原有 Protobuf Service 接入。Manager 查找路由，Mutable PG 执行 Raft 操作。Heartbeat 在同一次网络 RPC 中按所属 Shard 批量调度，并按原请求顺序回填响应。空批次立即完成。
- Raft 和 Immutable PG 发出的网络请求直接使用 Transport。Raft RPC 回调仅弱引用发起请求的实例，实例删除后到达的响应不会交给同名的新实例。
- 创建和恢复完成后才发布可用路由。激活保留现有 Raft 操作和 Revision。删除先撤下数据和 Peer RPC 入口。进入 Mutable Raft 停止阶段后，即使清理失败也保持隔离。Raft 停止提交 Apply 和 AppendEntries，排空已提交的操作和日志追加，再关闭并删除日志。对象删除等待已提交的读 IO，并记住尚未处理的 Blob。清理成功后才注销路由和实例。Immutable PG 继续拒绝不安全的破坏性删除。
- OSD 先关闭接入，排空在途 RPC，停掉 ControlPlane，再停 Shard 的 Raft 执行与 PG 实例。Transport 和 LocalStore 随后关闭。PG Manager 等待在途创建、恢复和删除结束，重复 stop 共享同一结果。

后续拆分 Raft Core 和 Driver 时，调整点位于 `mutable/raftgroup/` 及 Mutable PG 的 Raft 调用适配。DataPlane 继续使用协议对象，PG Manager 继续使用实例和生命周期接口。


## 删除失败与崩溃恢复

Raft 日志删除先于对象删除。若删除过程中崩溃，且下次启动扫描到缺少 PG 日志或配置 Blob 的对象，恢复以 `-EUCLEAN` 退出并保留盘上内容。当前磁盘格式没有删除事务记录，恢复无法仅凭孤立对象判定应该清理还是保留。此时需要先核对副本、备份和磁盘元数据，再修复或重建该 OSD。
