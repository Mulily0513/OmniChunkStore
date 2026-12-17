# PG 模块

```text
Shard Transport → DataPlane → 本地 PGManager → Mutable PG → RaftGroup / StateMachine / DiskLog
                                            → Immutable PG → Replication / ObjectStore
ControlPlane → PG Lifecycle → 目标 Shard 的 PGManager
Mutable PG / Immutable PG → Transport / LocalStore → Runtime
```

```text
pg/
├── manager.h / manager.cc
├── types.h / events.h
├── blob_types.h / blob_recovery.h
├── mutable_runtime.h
├── mutable/
│   ├── pg.h / pg.cc
│   ├── runtime.cc
│   ├── chunk_state_machine.h / chunk_state_machine.cc
│   └── raftgroup/
└── immutable/
    ├── pg.h / pg.cc
    ├── replication.cc
    └── recovery.cc
```

## 公共接口和资源归属

PGManager 对数据面提供 `process`、`stat` 和 `list`。启动恢复、创建、激活、删除、端点更新和成员变更由控制面的 `pg_lifecycle` 协调，交给目标 Shard 的 PGManager 执行。控制面语义与状态所有权见 [重构验收记录](../../../docs/architecture/chunkserver-monitor-refactor.md)。

每个 Shard 的 PGManager 独占按 `(pool_id, pg_id)` 索引的本地注册表，持有 Mutable 或 Immutable PG。数据请求直接查本地实例，不读全局路由表，也不会跨 Shard 转发。控制面跨 Shard 投递生命周期操作时携带实例代际，避免过期管理操作作用于重建后的同名实例。

Mutable PG 持有 Raft、StateMachine 和所属 Shard 的连接缓存引用。DiskLog 由 Raft 持有。Mutable Runtime 创建和恢复资源，并保留 RaftGroup 的 Shard 级执行索引、批量 Heartbeat、Poller 和共享客户端。Immutable PG 持有 ObjectStore 和固定成员复制状态。两者共享实例管理、关闭、Stat 和 List 语义，写入和成员变更继续遵循各自原有规则。

## 请求和生命周期

- Client RPC 经 Transport 和 DataPlane 进入 PG Manager，在所属 Shard 由目标实例执行。WriteRing 继续由 Transport 持有。
- AppendEntries、Vote、SnapshotCheck、InstallSnapshot、TimeoutNow 和 Heartbeat 都从目标 Shard 的 DataPlane 进入。PGManager 查找本地实例，Mutable PG 执行 Raft 操作。Heartbeat 由发送端按目标 Shard 分批，接收端在本地处理，并按批内请求顺序回填响应。
- Raft 和 Immutable PG 发出的网络请求直接使用 Transport。Raft RPC 回调仅弱引用发起请求的实例，实例删除后到达的响应不会交给同名的新实例。
- 创建和恢复完成后才发布可用路由。激活保留现有 Raft 操作和 Revision。删除先撤下数据和 Peer RPC 入口。进入 Mutable Raft 停止阶段后，即使清理失败也保持隔离。Raft 停止提交 Apply 和 AppendEntries，排空已提交的操作和日志追加，再关闭并删除日志。对象删除等待已提交的读 IO，并记住尚未处理的 Blob。清理成功后才注销路由和实例。Immutable PG 继续拒绝不安全的破坏性删除。
- OSD 先关闭管理请求接入，再并行排空 Shard 监听器、停止 ControlPlane 和停止 PG。不能先等完 RPC 再停 PG：失去多数派时，PG 停止流程负责结束仍持有 RPC 回调的提案。上述三者全部完成后才关闭出站连接和 LocalStore。

## 删除失败与崩溃恢复

Raft 日志删除先于对象删除。若删除过程中崩溃，且下次启动扫描到缺少 PG 日志或配置 Blob 的对象，恢复以 `-EUCLEAN` 退出并保留盘上内容。当前磁盘格式没有删除事务记录，恢复无法仅凭孤立对象判定应该清理还是保留。此时需要先核对副本、备份和磁盘元数据，再修复或重建该 OSD。
