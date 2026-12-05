# Immutable Pool（第一版）

## 范围

一个 Pool 选择一种模型，创建后不支持切换：

| 模型 | 写入接口 | 副本机制 |
| --- | --- | --- |
| Mutable（默认，旧 Pool 不变） | `WriteAt` | 现有 Multi-Raft |
| Immutable | `PutChunk` | 固定 Primary 协调，全体副本持久化确认 |

Immutable 数据路径没有 Raft 实例、数据日志、选举或心跳计时器。Monitor
仍用既有 etcd 管理 Pool、成员和放置；不为每个 Chunk 保存中心化映射。

## 使用

```sh
admin --monitor <monitor>:3333 pool create \
  --name immutable --mode immutable --pg-count 8 --pg-size 3
```

Go SDK 的 `Client` 同时实现 Mutable `ChunkStore` 和 `ImmutableChunkStore`。
后者仅暴露 `PutChunk` 及公共 `ChunkAccess` 操作，不包含 `WriteAt`。
读取、查询、列举和删除仍使用 `ReadAt`、`Stat`、`ListChunks`、`Delete`。
`WriteAt` 在 Immutable Pool 中被拒绝；`PutChunk` 在 Mutable Pool 中被拒绝。
SDK 沿用已有短读约定：返回实际读取长度和 nil，不新增 EOF 语义。

- ChunkID 由调用方生成，同一个 Pool 内必须唯一且永不复用。
- 相同 ID、相同 SHA-256 和大小：幂等成功；不同内容：`ErrConflict`。
- 数据最大 4 MiB，可以创建零长度 Chunk。
- 删除保留持久化 tombstone，之后同 ID 的 Put 返回 `ErrDeleted`。
- 删除不存在的 ID 也写入 tombstone，阻止延迟请求复活它。
- 超时/失败是结果未知，不能推断“未创建”；调用方可以用同 ID、同内容重试。

## 持久化与复用

1. Primary 使用既有 RPC 连接缓存向固定副本集发送 PREPARE。
2. 每个副本写入 SPDK Blob，刷新数据后，持久化 PREPARED 记录并再次刷新。
3. 全体准备成功后发送 PUBLISH；全体发布记录持久化成功后才响应 Put 成功。
4. 读取仅在固定 Primary 上执行，拒绝未完成记录，并检查 SHA-256。
5. Delete 先持久化并刷新 tombstone，再用 SPDK resize 回收数据簇；保留 ID 元数据。
   在这两步间崩溃不会复活数据；重试 Delete 可完成尚未完成的回收。

复用现有 Protobuf/RPC、路由、线程模型、对象表和 SPDK BlobStore；摘要使用
OpenSSL EVP SHA-256。没有自制传输、哈希库或第二套 WAL。`recovery.cc` 使用
SPDK 恢复 PG 配置和对象索引，不复制 Ceph 的 PG 日志和 Peering 状态机。

持久化屏障调用 SPDK 的 `spdk_bdev_flush`。当前固定版本的 io_uring bdev
没有实现 FLUSH，因此增加一个小型依赖补丁：复用 liburing 的
`io_uring_prep_fsync` 和 SPDK 已有提交/完成队列，不自建同步线程。
补丁保存在 `cmake/patches/spdk-uring-flush.patch`，依赖构建自动应用。
其他不支持 FLUSH 的设备仍返回错误，不会把未持久化的数据报告为写成功。

代码位于 `src/chunkserver/pg/immutable/`：`pg` 管理 Chunk 状态，`replication`
协调副本，`recovery` 创建/恢复配置；公共 Put 协议位于 `api/proto/chunkserver/`，
副本内部协议位于 `src/chunkserver/transport/protocol/`。

## 明确限制

这是固定拓扑的可验证版本，不是生产级自动恢复实现：

- 固定 Primary 为成员列表的第一个 OSD；缺少任何副本时不允许写成功。
- 不支持自动换主、在线换成员、扩缩容重映射、补副本和后台修复。
- Monitor 不对 Immutable Pool 自动重平衡；OSD 检测到配置变化后拒绝服务。
- 禁止删除整个 Immutable Pool，避免 PoolID 重用及未实现的退役屏障问题。
- PG epoch 固定为 1，仅用于校验固定配置，不代表已经实现租约/fencing。
- tombstone 无回收期限；读范围请求当前会读取完整 Chunk 校验，尚未做性能优化。
- 盘彻底丢失需要运维修复，不能把同 ID 的空 PG 直接当作恢复完成。

后续完善的重点是安全重配置、完整性扫描和副本修复，而不是引入 Multi-Raft。
JuiceFS 文件数据适配现仅使用 Immutable Pool，具体边界见下一节。

## JuiceFS 文件数据路径

`JuiceFS FS/VFS → CachedStore → object/omnistore.go → ImmutableChunkStore.PutChunk`
直接创建新块，读取使用 `ReadAt`，删除写入 tombstone。适配层不持有 `WriteAt`
接口，没有 Mutable fallback、可变 manifest、mtime 辅助块或额外 Redis 对象索引。
Redis 仍仅作为 JuiceFS 自身的文件系统元数据引擎。

文件覆盖、截断和 compact 由 JuiceFS 生成新的 slice/block ID 并更新文件引用；
这不等于对底层同一 ChunkID 进行覆盖。相同 key 的不同内容 Put 会返回冲突。
空对象直接创建零长度 Chunk，不再使用额外 empty marker。

JuiceFS demo 和 OmniStore 的 JuiceFS performance 入口也创建 Immutable Pool；
demo 会校验既有 Pool 的类型、ID 和 PG 布局，不把旧 Mutable Pool 当作可用后端。
不会自动转换或清除旧数据；已有 Mutable demo 必须显式迁移数据或使用新的项目。
重新 format 后若 JuiceFS 的 slice ID 分配重新开始，也不能复用原来的 Pool/key
命名空间；应使用新的卷名或 endpoint 路径前缀，避免复用已删除或已存在的 ID。

当前单个物理对象最多 4 MiB；压缩/加密后的实际字节也必须满足该上限。
不支持通用对象覆盖、adapter multipart、delimiter listing、任意超大对象和
对象存储上的可变 sync checkpoint。这些不是本次文件路径通过的验收内容。
文件 mtime 来自 JuiceFS 元数据；SDK 暂无持久化 Chunk 创建时间，因此 Head/List
只提供保守的观察时间，不能据此宣称已支持基于年龄的 orphan GC。
幂等重试比较的是实际存储字节：SDK 的内部重试复用同一 payload；加密调用方
在结果未知时不能重新生成不同随机密文并用同一 key 重传。这类故障恢复仍需验证。

`make integration-juicefs` 强制新建 Immutable Pool（拒绝 Mutable 写的实时断言），
覆盖 create-only 契约、取消、加密、缓存边界/并发/预取/writeback/压缩、FS/VFS、
文件系统上的 S3 gateway、compact 和 FUSE/WebDAV/ioctl E2E。
不再运行要求直接对象覆盖的通用 ObjectStorage 和 sync checkpoint 契约。

## 测试入口

`make unit` 包含摘要与 SDK 错误映射、Pool 模式持久化兼容性检查。
`make integration-omnistore` 创建全新三 OSD 集群，保留现有 Mutable SDK 测试，
再覆盖 Immutable 幂等/冲突、并发新 ID、两个客户端同时创建同 ID、零长度/4 MiB、范围读、List、删除防复活，
单副本停止拒绝写成功，以及三个 OSD 同时 SIGKILL 后重启读取和幂等重试。
测试结束清理本次项目的数据卷，复用构建/依赖缓存。

这些检查不是网络分区、存储故障注入或生产持久性认证；仍需专门故障测试完善边界。

故障恢复测试现有独立入口 `make robustness-immutable`；`make robustness-mutable`
保留 WriteAt 模型，`make robustness` 顺序运行两者，前一套失败时停止。
Immutable 使用新 ID Put、相同字节重试、冲突、删除和防复活模型，不复用 Mutable
最终覆盖值模型。测试仍是保留原盘、恢复原固定节点的受控 smoke 场景，
不代表自动换主、丢盘补副本或精确崩溃点已实现；细节见 `tests/robustness/README.md`。

## 本轮发现并修复的问题

| 问题 | 根因 | 修复 |
| --- | --- | --- |
| OSD 收不到新增 Pool | 增量 PGMap 只响应 OSD 已知 Pool，未知 Pool 被过滤 | OSD 请求发现新增 Pool；普通客户端保留原来的 Pool 过滤语义 |
| PG 创建失败后不能重试 | 在异步创建完成前就确认了 Pool 版本，Monitor 返回 SameVersion | 创建期间保留旧版本，待本地 PG 创建完成后再确认 |
| Immutable 创建返回 ENOTSUP | 当前 io_uring bdev 不支持 FLUSH，BlobStore 设备的 flush 回调也不能直接使用 | 调用公开 bdev Flush API；以小型依赖补丁接入 liburing fsync |
| 同 ID 并发重试最终返回 unavailable | SDK 将业务 busy 状态当成路由失效，排除了仍然有效的固定 Primary | busy 重试原节点；保留旧 Leader/节点失效的排除逻辑，增加单元和真实集群并发测试 |
| JuiceFS 加密块并发读耗尽重试 | Immutable 读请求也占用独占 busy 标记，读者互相拒绝 | 改用共享读引用计数；创建/删除/副本修改和回收仍排斥在途读，不降低删除安全性 |

2026-10-04，增强版 `make integration-omnistore` 已通过，日志目录为
`tests/results/20261004-040213-63262/`。使用两个 Immutable PG、每 PG 三副本，
同时保留 Mutable SDK 检查。故障注入选择一个不是这两个 PG Primary 的 OSD，
并在每次失败写前确认对应 Primary 可访问，避免把路由失败误当作复制正确性证明。

SDK 重试分类修复后，`make integration-juicefs` 再次完整通过，日志目录为
`tests/results/20261004-040409-63865/`，覆盖现有 object/chunk/fs/vfs/gateway/sync、
compact 和 FUSE/命令行/网关 E2E。它验证的是现有 Mutable 路径没有回归，
不代表 JuiceFS 已迁入 Immutable。C++ 单元测试、Monitor/admin Go 测试及
Go SDK `go test -race ./...` 均通过。

测试均复用已有构建镜像，结束后已移除各自临时集群及数据卷；未清理其他项目的资源。

2026-10-04，JuiceFS 文件路径迁入 Immutable 后，三 OSD、8 PG、每 PG 三副本的
`make integration-juicefs` 连续两轮通过：
`tests/results/20261004-043947-68341/` 和 `tests/results/20261004-044252-69177/`。
后者额外检查真实文件覆盖会创建新 ID，并直接回读底层旧块确认内容未改变。
两轮均覆盖 create-only、取消、加密、缓存、FS/VFS、文件 gateway、compact 和
FUSE/S3 gateway/WebDAV/ioctl；直接对象覆盖和 sync checkpoint 不在此范围。
读并发回归使用 16 个调用者、4 MiB 同一对象、SDK 不重试，避免靠增大重试掩盖 busy。
Go SDK race 测试、适配单元测试、admin Go 测试和 C++ Immutable 单元测试通过。
首次迁入测试因读独占标记失败，日志保留在 `tests/results/20261004-043410-67119/`。
demo 和 performance 编排已更新并静态校验；本次没有执行性能 benchmark。
