# Immutable 性能优化记录

> 历史记录：本文测试的是固定 Primary 版本，不代表当前 [Immutable V1](architecture/immutable-replication.md) 的架构或性能。

## 测试环境与结论边界

2026-10-06 在同一 Docker Desktop 主机上顺序执行 `make performance` 和
`make performance-rados`。每次创建新集群并清理临时容器、网络和数据卷；复用
已有镜像及构建/依赖缓存，没有重新拉取或重复构建 Docker 镜像。

两侧运行时拓扑均为 3 Monitor、3 OSD、1 Redis、1 JuiceFS 客户端，8 PG、3
副本。JuiceFS 参数：4 threads、每线程 64 MiB 大文件、每线程 100 个 128 KiB
小文件、bench block 1 MiB、format block 4 MiB、compression none、cache-size 0。
`SKIP_DROP_CACHES=true`：没有清空内核缓存，读取不是冷盘测试。Cache 两行均为
0 operations，不能标记为缓存测试通过或据此比较性能。

RADOS 现有缓存镜像为 amd64、FileStore；OmniChunkStore 为原生 arm64、SPDK
io_uring。因此这是当前开发环境的参考基线，不代表相同架构/现代 BlueStore 的
生产性能结论。单次 bench 仅数秒，有调度和缓存噪声；最终结论需要增加负载、
交替重复多次并比较中位数。

## Go 路径的 profile 与内存优化

新增可选 `OMNISTORE_PERF_PROFILE=1`，使用 JuiceFS 已有的单工作进程测试模式
`JFS_SUPERVISOR=test` 和标准 pprof。不会修改 JuiceFS 核心；采集 30 秒 CPU、
bench 前后 allocs 差分和 heap。采样轮不用于 Omni/RADOS 性能基线。

此前误采了 mount watchdog：CPU 样本为零，只有初始化分配，不能作为性能证据。
已改为单工作进程且核对 mount 命令行；启动失败/空 profile 轮次全部排除。
有效优化前 profile：`20261006-015022-39540/profiles/`；优化后：
`20261006-015507-41267/profiles/`。均为 256 MiB 大文件、每线程 1000 个小文件。

| 累计分配热点 | 优化前 | 优化后 |
| --- | ---: | ---: |
| 整轮 alloc_space | 14869.35 MiB | 3976.95 MiB |
| `io.ReadAll` | 7726.82 MiB | 不再是大分配热点 |
| 普通 `proto.Marshal` | 1570.42 MiB | 改为官方 `proto.Buffer.Marshal`，grow 302.39 MiB |
| TCP CallProto 自身分配 | 1542.96 MiB | 73.59 MiB |
| 适配层 `read` 自身分配 | 1508.14 MiB | 直接返回 SDK 实际响应数据，不再分配目标数组 |
| protobuf bytes 解码 | 1540.91 MiB | 1521.70 MiB，保留官方解码和独立数据所有权 |

整体累计分配减少约 73.3%，不是常驻内存下降 73.3%。CPU 样本总量由 17.31 秒
变为 15.07 秒；这两轮采样受调度影响，不能据此宣布吞吐提升/超过 RADOS。

实现边界：

- `bytes.Reader` 已知剩余长度时用一次分配加 `io.ReadFull`，不反射私有字段；
  其他 reader 继续有上限的 `io.ReadAll`。剩余偏移、空内容和超大块语义不变。
- SDK `ReadChunk(off, length)` 返回调用方拥有的实际 payload，`ReadAt` 复用同一
  路径并复制到调用方目标数组；两种池共享读取逻辑，Immutable 写入仍只有 Put。
- TCP 使用标准库 `sync.Pool` 和官方 `gogo/protobuf.Buffer`，写完请求后复用
  scratch 接收应答，解码结束才归还；超过 8 MiB 的 scratch 不保留。反序列化
  仍复制 bytes 字段，旧返回值不会被后续 RPC 覆盖，已有专项测试和 race 验证。
- 新增 C++ `read:buffer_allocate/checksum/response_copy` 指标；此轮未移除任何
  checksum，也未改三副本 PREPARE/PUBLISH、持久化屏障或 tombstone。

### 本轮不带 pprof 的三轮交替对照

两侧使用 8 PG/3 副本、3 Monitor/3 OSD/Redis/JuiceFS、4 threads；每线程
256 MiB 大文件和 1000 个 128 KiB 小文件。Omni 每 OSD 24 GiB 稀疏设备。
六轮全部通过，每轮清理后才启动下一集群。以下为逐指标中位数：

| 项目 | Immutable | RADOS | 当前差距 |
| --- | ---: | ---: | --- |
| 大文件写 MiB/s | 242.64 | 265.34 | RADOS 1.09 倍 |
| 大文件读 MiB/s | 1347.47 | 2467.40 | RADOS 1.83 倍 |
| 小文件写 files/s | 326.4 | 568.7 | RADOS 1.74 倍 |
| 小文件读 files/s | 2046.8 | 3228.5 | RADOS 1.58 倍 |
| Stat files/s | 21418.0 | 24562.8 | RADOS 1.15 倍 |
| FUSE ms/op | 0.89 | 0.54 | Omni 耗时 1.65 倍 |
| Update meta ms/op | 0.56 | 0.43 | Omni 耗时 1.30 倍 |
| Put object ms/op | 27.98 | 21.98 | Omni 耗时 1.27 倍 |
| Get object ms/op | 4.01 | 2.10 | Omni 耗时 1.91 倍 |
| Delete object ms/op | 9.18 | 2.79 | 操作数不同，只作诊断参考 |

Omni 样本：`20261006-020121-43932`、`20261006-020348-45475`、
`20261006-020612-47067`；RADOS：`20261006-020252-45052`、
`20261006-020514-46605`、`20261006-020741-48441`。

Put 每轮均 4256 次，Get 均 4260 次。Delete 次数 Omni 为
3843/4256/3705，RADOS 为 3076/4253/4256；Cache 两行仍为 0 次。
两侧绝对吞吐都低于之前那组三轮；没有同一时段的旧代码 A/B，不能据此将变化
归因于 SDK 优化，也不能把累计分配下降 73.3% 宣称为吞吐提升 73.3%。当前仍
未达到全面超过 RADOS 的目标。

新细分指标在第一轮显示：各 OSD 读 backend_io 均值约 1.07–1.28 ms，完整
SHA-256 校验约 0.18–0.21 ms，response_copy 约 43–46 μs，buffer_allocate
约 0.65–1.12 μs。因此不盲目更换分配器，下一步重点拆分 I/O 完成等待与调度。
这些是整轮混合负载统计，不能直接视为纯大文件或纯小文件的阶段耗时。

还发现 SPDK 采样入口挂在 Mutable Raft 定时器中：Immutable 没有调用，报告
`count=0` 是未采样，不是 Reactor 利用率为零。已将其改为各 OSD 数据 shard
独立的 500 ms poller，仅 shard 0 采共享 bdev，停止 RPC 前注销；不依赖 PG
类型或数量。忙闲比例是受管 SPDK 数据线程的统计，不等同于宿主 CPU 利用率。
采样修复已编译通过并在 `20261006-021934-51177` 的真实 Immutable 集群验证：
三个 OSD 均导出了忙闲和设备队列指标，OSD1 收集 28 个样本，忙比例平均
0.292、最大 0.603，QD 平均 1.18、最大 11。该轮用于观测验证，不加入此前
六轮中位数。指标已能采到，但这些整轮均值尚不能区分大文件与小文件阶段。

### TCP 辅助线程继承单核亲和性

上述真实集群 `/proc/7/task/*/status` 显示：OSD1 的 Reactor、TCP 辅助线程、
gRPC/Civetweb 工作线程的 `Cpus_allowed_list` 都为 `0`，即普通线程从 SPDK
启动线程继承了单核绑定，而非容器 CPU quota 限制（`cpu.max=max 100000`）。
因此阻塞网络线程与轮询 Reactor 在同一核竞争，需测量解除绑定后的效果。

本次只修改 TCP：accept 线程调用 SPDK 自带 `spdk_unaffinitize_thread()`，
其后创建的连接读写线程继承可调度掩码；TCP 客户端读写线程启动时也调用该
接口。Reactor 本身保持绑定，回调仍投递到原 SPDK 数据线程，不改任何持久化
协议。参考已有 SPDK env 实现和 Ceph `src/blk/spdk/NVMEDevice.cc` 的同名
接口使用，不自写 CPU mask/线程调度器。gRPC 和指标 HTTP 工作线程暂未修改。

改后真实进程验证：TCP 辅助线程掩码已变为 `0-10`，Reactor 和 io_uring
内核 worker 仍为 `0`，未擅自更改底层 io_uring/SPDK 调度。改后 Omni 样本
`20261006-022302-52651` 与随后 RADOS `20261006-022442-53821` 均完整通过：

| 项目 | Immutable | RADOS |
| --- | ---: | ---: |
| 大文件写 MiB/s | 198.01 | 248.90 |
| 大文件读 MiB/s | 1570.86 | 2689.16 |
| 小文件写 files/s | 320.4 | 562.2 |
| 小文件读 files/s | 2418.3 | 2632.3 |
| Stat files/s | 21705.2 | 25802.8 |
| FUSE ms/op | 0.93 | 0.58 |
| Update meta ms/op | 0.61 | 0.42 |
| Put object ms/op | 32.12 | 23.29 |
| Get object ms/op | 3.26 | 1.98 |

这是线程调整后的单组，不冒充三轮中位数。相对前一 Omni 观测轮，读取变快，
写入没有明显改善；仍未超过 RADOS，不能仅凭这一组将读提升归因于线程改动。
调整后已重新执行网络隔离/SIGKILL，旧版本故障通过不替代本版本验证：

| 场景 | 结果目录 | 历史操作数 | 结果 |
| --- | --- | ---: | --- |
| OSD1 网络隔离 10 秒，原 IP 恢复 | `20261006-022607-54336` | 2813 | 通过，成功 Put 1178、Read 589、Delete 145，mismatch=0 |
| OSD1 SIGKILL，原卷重启 | `20261006-022854-55153` | 3159 | 通过 |

两轮均使用 90 秒负载、30 秒连续 PG 健康窗口和完整恢复后历史校验。临时项目
容器、网络、数据卷已清理；宿主仍有约 108 GiB 可用。没有全局 prune、没有
重复构建 Docker 镜像，也没有把这两个恢复场景表述为全量集成全部通过。

### 当前 SDK/适配层版本的故障复测

| 场景 | 结果目录 | 历史操作数 | 结果 |
| --- | --- | ---: | --- |
| OSD1 SIGKILL、原数据卷重启 | `20261006-020946-48967` | 3154 | 通过 |
| OSD1 网络隔离 10 秒、原 IP 恢复 | `20261006-021237-49869` | 2883 | 通过 |

均运行默认 90 秒负载、8 PG/3 副本、30 秒连续健康窗口，包含恢复后内容校验、
幂等写、内容冲突拒绝和 tombstone 防复活。SDK 与 robustness 模型的 race
测试、SDK vet、JuiceFS `TestOmniStore`、C++ `test_immutable` 均通过。
这两个故障场景不等于完整恢复矩阵；全量集成仍待最终优化后运行。

另一个样本 `20261006-015902-42775` 在 bench 正在执行时编辑了脚本，导致
Bash 后续解析失败。即使打印了结果，也无成功标记，已排除并清理；之后上述
六轮使用冻结的脚本，均完整成功。

## 不可降低的语义

- Put：全部 3 个固定副本 PREPARE 持久化，再全部 PUBLISH 持久化，才能 ACK。
- 数据、PREPARED 记录、PUBLISHED 记录间的持久化屏障不删除。
- SHA-256 内容检查、冲突拒绝、超时结果未知、持久化 tombstone 保持不变。
- 路由缓存只作为提示；OSD 仍检查成员/角色，失败失效并重新发现。
- Immutable 仍为固定 Primary，没有新增自动选主或 Multi-Raft。

## 已实施的优化

| 改动 | 证据/边界 |
| --- | --- |
| SDK 缓存 ClusterMap 和 PG Leader 提示 1 秒 | Monitor `get_cluster_map` 总调用由基线 1466 次降至缓存版本 73 次；错误失效、并发 generation fencing、TTL、取消和排除节点均有测试 |
| Go TCP 使用标准库 `net.Buffers.WriteTo` | 合并 header/service/method/body 写入，不更改帧、超时和应答检查 |
| Immutable PUBLISH 不复制 PREPARE payload | 发布消息只保留 identity/hash/trace；原 payload 移交复制操作 |
| SHA-256 直接读取 `string_view` | 移除整块临时 string，仍逐次验证完整 Chunk 内容 |
| C++ Protobuf 直接 `AppendToString` 到最终 frame | 消除 request/response body 再拼接到 frame 的全量复制，仍使用官方 Protobuf 编码 |
| SPDK 持久化 flush 批处理 | 同一 shard 仅合并未提交屏障；晚到请求必须进入下一批，全部 callbacks 等物理 flush 完成才返回 |
| 补齐 PREPARE/PUBLISH 与 flush 指标 | `durable_flush` 是逻辑等待，`device_flush` 是物理提交，不能简单相加 |

批量屏障参考本地 Ceph `src/os/bluestore/BlueStore.cc::_kv_sync_thread` 的
“先取批次，再 flush，完成后确认”思路；底层仍调用 SPDK `spdk_bdev_flush` 和
已有 io_uring fsync 实现，不自制 I/O 同步线程。该源码参考不表示本次 RADOS
镜像使用 BlueStore。

## 单次基线与优化结果

吞吐越高越好；耗时越低越好。结果目录均在 `tests/results/`。

| 项目 | 优化前 Immutable | SDK/复制优化 | 加入 flush 批处理 | RADOS 参考 |
| --- | ---: | ---: | ---: | ---: |
| 大文件写 MiB/s | 125.35 | 248.09 | 327.65 | 204.29 |
| 大文件读 MiB/s | 658.66 | 1262.44 | 1717.14 | 1631.79 |
| 小文件写 files/s | 214.4 | 393.5 | 456.4 | 629.0 |
| 小文件读 files/s | 608.8 | 2332.8 | 2862.8 | 1406.3 |
| Stat files/s | 12633.0 | 9452.9 | 13287.6 | 17955.1 |
| FUSE ms/op | 1.76 | 0.88 | 0.69 | 0.68 |
| Update meta ms/op | 0.88 | 0.59 | 0.44 | 0.87 |
| Put object ms/op | 90.82 | 44.57 | 34.31 | 31.91 |
| Get object ms/op | 14.86 | 5.48 | 4.43 | 4.71 |
| Delete object ms/op | 8.86 | 2.81 | 1.98 | 15.95 |

原始日志目录：

- 优化前：`20261006-001333-12566`
- RADOS：`20261006-002157-14163`
- SDK/复制优化：`20261006-005520-20927`
- flush 批处理：`20261006-011255-25064`

批处理版本每 OSD 仍完成 2340 次逻辑屏障，而实际物理 flush 为
1645/1642/1664 次，减少约 29–30%。逻辑屏障平均等待约 1.8 ms，物理 flush
平均约 0.72–0.73 ms（OSD1/2）；这是合并屏障的收益，不是提前确认。

尚不能宣布所有项目超过 RADOS：小文件写、Put、Stat 和 FUSE 仍有差距；大文件
读只领先约 5%，单次样本不足以证明稳定领先。Stat/元数据主要涉及 JuiceFS、
FUSE 和 Redis，不应全部归因为 Chunk 数据路径。Delete 统计操作数不同，不能
仅比较该均值就宣称相同工作量下获胜。

### RADOS 复跑波动

`20261006-012052-27396` 使用相同短负载复跑，结果为：大文件写 302.50 MiB/s、
大文件读 2539.73 MiB/s、小文件写 834.6 files/s、小文件读 3896.1 files/s、
Stat 27583.7 files/s；FUSE/Update meta/Put/Get/Delete 分别为
0.49/0.33/24.20/2.61/5.51 ms/op。

因此上表旧 RADOS 样本不能作为稳定获胜依据。对照这次复跑，批处理版本只在
大文件写吞吐和 Delete 均值上领先，其他项目仍落后或波动显著。后续冻结代码，
使用 256 MiB 大文件、每线程 1000 个 128 KiB 小文件，交替运行两侧三轮，
比较中位数；所有原始样本保留，不能挑选最慢的 RADOS 作为对照。

长负载第一次试跑 `20261006-012319-28041` 配置 8 GiB OSD，触发 `-ENOSPC`：
现有 LocalStore/BlobPool 每个对象预分配 4 MiB，4000 个小文件就需约 15.6 GiB
逻辑容量，加上大文件和空闲池，8 GiB 无法容纳。宿主机仍有约 107 GiB 空闲，
不是宿主磁盘耗尽。已主动终止这个确定无法完成的样本并清理临时卷；没有成功
标记，不计入性能统计。正式长负载样本改为每 OSD 24 GiB 稀疏设备，负载参数
与 RADOS 保持相同；每个项目清理后才开始下一项目。这也说明后续需要为
Immutable 评估按有效长度分配 Blob，不能长期把小对象都按 4 MiB 预留。

### 冻结代码后的三轮长负载

两侧每线程 256 MiB 大文件、1000 个 128 KiB 小文件，4 threads；其余参数不变。
交替执行 Omni/RADOS，六轮全部成功。以下是逐指标的三次中位数，不是挑选某一
整轮当作最佳结果，也不等同于显著性检验。

| 项目 | Immutable 中位数 | RADOS 中位数 | 当前差距 |
| --- | ---: | ---: | --- |
| 大文件写 MiB/s | 321.95 | 354.64 | RADOS 1.10 倍 |
| 大文件读 MiB/s | 1434.97 | 2684.86 | RADOS 1.87 倍 |
| 小文件写 files/s | 459.6 | 626.0 | RADOS 1.36 倍 |
| 小文件读 files/s | 2455.8 | 3221.0 | RADOS 1.31 倍 |
| Stat files/s | 18939.8 | 29195.2 | RADOS 1.54 倍 |
| FUSE ms/op | 0.62 | 0.45 | Omni 耗时 1.38 倍 |
| Update meta ms/op | 0.45 | 0.43 | Omni 耗时 1.05 倍 |
| Put object ms/op | 19.86 | 16.81 | Omni 耗时 1.18 倍 |
| Get object ms/op | 3.36 | 1.83 | Omni 耗时 1.84 倍 |
| Delete object ms/op | 5.50 | 2.91 | 操作数不等，只作诊断参考 |

Omni 原始样本：`20261006-012620-30464`、`20261006-012830-31857`、
`20261006-013038-33211`；RADOS 原始样本：`20261006-012742-31455`、
`20261006-012950-32802`、`20261006-013200-34179`。

吞吐样本范围：

| 项目 | Immutable 三轮 | RADOS 三轮 |
| --- | --- | --- |
| 大文件写 | 312.61 / 350.57 / 321.95 | 354.64 / 310.95 / 362.73 |
| 大文件读 | 1429.00 / 1434.97 / 1575.33 | 2798.49 / 2371.93 / 2684.86 |
| 小文件写 | 438.6 / 459.6 / 467.1 | 626.0 / 495.3 / 856.8 |
| 小文件读 | 2335.0 / 2550.8 / 2455.8 | 3286.9 / 2231.5 / 3221.0 |

Put 每轮均 4256 operations，Get 每轮均 4260 operations；Update meta 每轮均
16043 operations。Delete 是 bench 期间的异步清理统计，Omni 操作数为
4226/3884/1404，RADOS 为 4226/3763/4256；不能把这六个均值当作等量独立
删除压测。Cache 均为 0 operations，仍然未测试。

当前准确结论：优化有收益，但三轮中位数没有全面超过 RADOS。不能继续引用
短负载的偶然领先作为最终结论。下一步优先为 Get/大文件读抓取调用栈和分配
profile，区分 RPC 编码/拷贝、SHA-256、SPDK I/O 和 GC，再优化小文件写的
PREPARE/metadata/flush 等待；保持持久化语义不变。Stat/元数据不能直接归因为
Raft 或 Chunk 后端。结束时所有本轮临时项目均已清理，宿主剩余约 108 GiB。

## 故障恢复中暴露的问题

1. **副本连接断开后缓存永久保留死连接**：Immutable 没有 Raft 心跳来帮助
   连接恢复，`get_connect` 一直返回 RetryLater。已增加 dead-channel 检查与
   异步重连，回调检查旧 channel 身份，避免覆盖更晚的 endpoint 更新。
2. **Monitor 重连死锁**：`inc_fail` 持有 `_state_mutex` 调用再次获取该锁的
   `connect`。已缩小锁范围；新增真实 gRPC 服务的重连单测，连续注入失败及
   Monitor 重启均通过。
3. **网络恢复时重连风暴**：失败探测反复销毁短命 Channel，SPDK poller 又
   高频请求重连，影响 gRPC 解析/backoff 进展并可能饿死正常请求。已保留每个
   endpoint 的 Channel，使用 gRPC 的 backoff reset，并限制 poller 重连频率。
   真实网络隔离复测已通过，见下面批处理版本恢复记录。

修复连接缓存后的 90 秒 SIGKILL 恢复测试
`20261006-005129-19909` 已通过 3128 条操作历史：1312 个成功 Put、656 个成功
Read、163 个成功 Delete、656 个冲突拒绝、163 个删除后重建拒绝，mismatch 为 0。
这次在 flush 批处理改动之前，不可当作批处理版本恢复已通过的证明。

flush 批处理单测覆盖：提交前不确认、晚到请求不挂靠在途 flush、合并等待请求、
失败传播/恢复、回调重入下一阶段、同步提交失败。SDK 的 `go test -race ./...`
和 `go vet ./...` 已通过。

批处理版本保持默认 90 秒负载、8 PG/3 副本、30 秒连续 PG 健康窗口：

| 场景 | 结果目录 | 历史操作数 | 结果 |
| --- | --- | ---: | --- |
| OSD1 网络隔离 10 秒，原 IP 恢复 | `20261006-011400-25811` | 2879 | 通过，1204 个成功 Put、602 个成功 Read、150 个成功 Delete，mismatch=0 |
| OSD1 SIGKILL、原数据卷重启 | `20261006-011632-26577` | 3162 | 通过，1330 个成功 Put、665 个成功 Read、164 个成功 Delete，mismatch=0 |

均验证已确认 Chunk 的恢复、相同内容幂等、冲突拒绝和删除后不能重建；故障期间
未知结果仍按未知处理，不将失败改为成功。这里只覆盖这两个故障场景，不代表
断电、磁盘损坏、完整故障矩阵或 Mutable 恢复全部通过。完整集成测试尚待最终
优化完成后执行，不把性能 bench 成功等同于所有正确性测试成功。
