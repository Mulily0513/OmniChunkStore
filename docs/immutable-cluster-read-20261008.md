# Immutable 跨 cluster 读取实验（2026-10-08）

## 范围与结论

依据现有分大小阶段指标和本地 SPDK 源码，定位并消除跨 cluster 读取的
串行提交。候选版本的 4 MiB 后端读取等待明显降低，但小文件性能没有
同步改善，端到端数字仍有波动，**不代表整体已超过 RADOS**。

稳定基线 ChunkServer SHA-256：
`03ac0f485095864519e7ebe294341144245af44654b6d71c186695a8362609df`。
并发读候选：
`a84d6ee9755053163278659f7fed6688d0fb384e9b52120525aedaabdf763df3`。
此前工作树还有其他未提交改动，上述 hash 标识实际测试产物，不是 Git commit。

## 根因与最小修改

当前 BlobStore cluster 为 1 MiB，JuiceFS 对象最大 4 MiB。
依赖源码 `spdk/lib/blob/blobstore.c` 的
`blob_request_submit_op_split_next()` 在上一段回调后才提交下一段；
`readv` 同样在 cluster 边界串行，并不能自动解决这一问题。

新增 `src/chunkserver/localstore/blob_read.h`，将请求按逻辑 cluster 边界
切分，仍逐段调用公开的 `spdk_blob_io_read()`，不依赖物理 LBA 连续性。
所有段共享一个聚合完成上下文、写入互不重叠的缓冲区。单 cluster 保持
原生直接调用。提交阶段有一个生命周期 pin，兼容同步失败、异步完成及
两者交错；任何子请求失败，都等其余请求结束后才返回，避免提前释放 DMA
缓冲区。所有回调在同一 SPDK thread 上，不增加线程或锁。

调用处只替换 `object_store::blob_readwrite()` 的读取和非对齐预读取，
后者也被 Mutable read/modify/write 共用。实际写入、数据 Flush、PREPARED /
PUBLISHED 元数据屏障、全固定副本 durable ACK、完整对象 SHA-256 和墓碑
均保持不变。没有修改 SPDK 实现、磁盘格式、缓存或 JuiceFS 核心代码。

## 先排除 iobuf 配置实验

通过官方 `scripts/rpc.py` 收集 `bdev_get_iostat`、`bdev_get_bdevs` 和
`framework_get_config iobuf`，保存完整 JSON。原生 I/O 统计是 bdev 完成
等待，包括排队；采样区间包含 format / mount / bench / cleanup，不是纯
物理介质延迟，更不是 P99。

当前 fork 默认 iobuf large 初始化值为 1052672 bytes。尝试放大至 4 MiB
不能绕过上层 BlobStore cluster 串行拆分，收益不稳定，已撤回可选配置代码
并恢复三份 OSD 配置。以下实验不混入最终 Omni / RADOS 对照：

| 配置 | run-id | 大文件读 MiB/s | Get ms/op |
| --- | --- | ---: | ---: |
| iobuf 4 MiB | 20261008-110412-56997 | 1741.81 | 3.15 |
| 默认 | 20261008-110603-58608 | 962.23 | 5.22 |
| iobuf 4 MiB | 20261008-110759-60029 | 1233.00 | 4.28 |
| 默认 | 20261008-110953-61412 | 1080.65 | 4.55 |

这四轮为临时可选配置版本 `ae13db...`；未配置时保持默认行为，但不能把它
标成 `03ac...`。两个更早的诊断启动失败 `110112-55506`、`110253-56317`
分别为不支持的 RPC 命令和 Bash 3 空数组问题，均在 bench 前失败，已修复
诊断脚本，不能计为存储测试通过。

## 并发读实测

共同配置：8 PG / 3 副本 / 每 OSD 1 Reactor / SDK 每 OSD 4 连接；
4 threads，每线程 256 MiB 大文件、1000 个 128 KiB 小文件；bench block
1 MiB、format block 4 MiB、compression none、cache-size 0。每 OSD 24 GiB
稀疏设备。复用已有镜像，不拉取或重建。SDK metrics 和 profiling 关闭，
分阶段 metrics 采样及原生 SPDK 快照开启。每轮全新临时集群，前一轮清理后
才启动后一轮。

完整相邻基线 / 候选：`20261008-111647-64525` / `20261008-112057-66078`。
两轮都有 `juicefs-bench.success` 和 `all suites passed`。

| 项目 | 基线 03ac | 并发读 a84d |
| --- | ---: | ---: |
| Write big file MiB/s | 360.20 | 289.30 |
| Read big file MiB/s | 1195.37 | 1258.80 |
| Write small file files/s | 394.1 | 401.8 |
| Read small file files/s | 1464.9 | 1270.2 |
| Stat files/s | 11929.9 | 10135.5 |
| FUSE ms/op | 0.68 | 0.69 |
| Update meta ms/op | 0.64 | 0.62 |
| Put object ms/op | 18.44 | 21.52 |
| Get object ms/op | 4.15 | 2.95 |
| Delete object ms/op | 1.82 | 7.07 |
| 4 MiB backend read 均值 ms | 14.8052 | 5.9159 |
| 小对象 backend read 均值 ms | 0.4855 | 0.4481 |

Put / Get / Delete 分别均为 4256 / 4260 / 4256 次。4 MiB backend read
均为 260 次，小对象均为 4001 次；阶段均值按三 OSD 的 sum / count 汇总，
不是平均各节点均值。backend 等待约下降 60%，不能用它替代端到端结果。
尤其候选的 Delete 出现明显慢样本，其他非读取项也有波动；完整表保留，
不能只选最好项。尚无足够轮次认证整体端到端收益或该慢样本的因果。

前一轮候选 `20261008-111441-63175`：大文件读 1414.50 MiB/s、Get
3.23 ms/op、Delete 1.92 ms/op，4 MiB backend read 7.1649 ms。
其前一轮为上述默认 iobuf 临时版本，因此只作阶段复现参考，不冒充
完全相同 hash 的对照组。小对象 backend read 0.4719 ms，未显示稳定改善。

最新已完成的三组 RADOS 对照仍见
[10:36 对照报告](juicefs-benchmark-comparison-20261008-1036.md)；它测试的是
03ac 版本，不与本实验的新数据拼接成“新三组中位数”。Ceph 的架构仿真、
FileStore / kernel cache 与 Omni io_uring O_DIRECT 差异依旧存在。

## 正确性门禁

新增 `test_blob_read`，覆盖非对齐 cluster 拆分、缓冲区不重叠、乱序完成、
部分子请求失败、同步失败、同步与异步交错、零长度 / 单 cluster 快路径及
整数溢出。已通过实际 Linux 容器执行，并通过 AddressSanitizer +
UndefinedBehaviorSanitizer。现有 `test_immutable`、`test_flush_batcher`、
`test_object_xattr`、`test_metric_handles` 同轮通过。生产二进制 hash 仍为 a84d。

真实恢复测试已加强：容量场景不再仅保存短 payload，而是为每个 ACK 写入
完整 4 MiB 数据，满盘后全三 OSD SIGKILL、原卷重启，再读取所有原始 ACK，
不重写对象来掩盖丢失。SDK 场景增加完整 4 MiB 及跨 cluster 范围读取，
并覆盖 Mutable 非对齐跨 cluster read/modify/write。

实际 `make integration-omnistore` 已通过，候选 hash 为 a84d：

- `20261008-112340-67753`：Immutable 契约、Mutable 完整 / 非对齐跨 cluster
  写读、必需 follower 停机拒绝 Put、三 OSD 全部 SIGKILL 后原卷重启，完整
  4 MiB 与跨边界范围读取均通过。
- `20261008-112533-67748`：独立 1 GiB / 1 PG / 3 副本集群，实际 ENOSPC
  日志确证；236 个已确认对象均有完整 4 MiB payload，16 个 fresh ID 被安全
  拒绝而非错误地标为墓碑。全三 OSD SIGKILL / 原卷重启后，236 个 ACK 的
  大小和完整原始数据以及删除墓碑全部验证，不靠重新 Put 修复。

候选的网络隔离恢复 `20261008-112655-69246` 也已通过：8 PG / 3 副本 /
32 workers / 2s interval / 90s workload / SDK 4 连接，OSD 1 断网 10s 后恢复，
校验 6025 个历史操作。该流量使用短 payload，**不是** 4 MiB 在途网络故障
覆盖；4 MiB 崩溃覆盖来自前两项，不混为同一场景。全量 unit、JuiceFS
integration、永久丢盘及 VM 掉电矩阵也未在本实验中完成。

## 后续诊断（独立于对照成绩）

`20261008-113002-70175` 在同一 a84d 后端上打开实际 FUSE worker 的 SDK
metrics、CPU pprof 和分配 profile，完整 bench 及所有诊断均通过。profiling
开销存在，不计入上面的 A/B 表，也不与 RADOS 拼接排名。

| SDK 混合请求阶段均值 ms | Put（4256 次） | Read（4260 次） |
| --- | ---: | ---: |
| placement | 0.885519 | 0.028060 |
| data_rpc | 18.597688 | 2.721978 |
| transport_pool_wait | 5.511025 | 0.557540 |
| transport_response_read | 12.633010 | 2.050821 |
| transport_response_unmarshal | 0.001551 | 0.058385 |

这些阶段有嵌套，不能再次相加为总耗时；`response_read` 包括服务端等待和
传输，不等于纯网络时间。扩大连接数可能只是将等待下推到 OSD，既往
[连接池实验](immutable-sdk-pool-20261008.md) 已出现此现象，因此暂不修改默认 4。
本轮大对象 backend read 6.0431 ms、小对象 0.4573 ms，再次显示大对象改善，
而没有解决小对象路径。

CPU profile 共 16.10 CPU-seconds，`Syscall6` flat 占 44.47%、`memmove`
6.96%；这不是“44% 时间都花在网络”的证据，FUSE / Redis 也包含 syscall。
差分分配 profile 共 4021.41 MiB，适配层 `omnistoreStorage.Put` flat 分配
1574.75 MiB（39.16%），Protobuf `unmarshalBytesValue` 1529.61 MiB（38.04%）。
分配量不是同时驻留内存；解码分配也不意味着其 CPU/耗时占比同样大。

已针对 Put 临时缓冲使用标准库 `sync.Pool`，只修改隔壁 JuiceFS
的 OmniStore 适配层和对应测试。保持完整对象和 4 MiB 上限，缓冲 lease
直到同步 SDK Put（包括重试）返回后才归还；不借用 bytes.Reader 私有字段、
不改变原数据所有权、不改 JuiceFS 核心。每个缓存 buffer 最大 4 MiB；
`sync.Pool` 由 Go GC 回收，不是严格的总内存预算或数据读缓存。

实际 adapter 的 race 测试已通过，包括最大 / 空对象、剩余 reader 数据、
不可变冲突、并发期间的 buffer lease、成功 / 错误 / 取消后的归还及大块后
写小块不暴露旧数据。第一次纯单元测试命令误继承 Compose 的集群 endpoint，
触发未启动集群的 live case 超时，未计通过；显式清空 endpoint 后重新执行
通过，live cases 正确跳过。真实集成并没有因单元测试通过而被自动计为通过。

相同配置的实际 profiling 复测 `20261008-113740-72913` 通过：

| 观测 | 优化前 113002-70175 | Put buffer 复用后 113740-72913 |
| --- | ---: | ---: |
| JuiceFS build ID | 2f718e099b0a4dcba304d8731fa2261c08b34301 | 547943f1cbb3b6c07040eca1fa4360f880b52796 |
| 差分总分配 MiB | 4021.41 | 2436.13 |
| adapter Put flat 分配 MiB | 1574.75 | 86.85 |
| ReadReply 解码 flat 分配 MiB | 1529.61 | 1516.61 |
| mount CPU profile samples / 30s | 16.10 CPU-s | 12.43 CPU-s |
| bench 报告进程 Memory MiB | 149.5 | 163.8 |
| 大文件写 MiB/s | 338.08 | 381.50 |
| 大文件读 MiB/s | 1551.53 | 1106.63 |
| 小文件写 files/s | 356.2 | 475.4 |
| 小文件读 files/s | 1418.7 | 2430.8 |
| Stat files/s | 8505.7 | 20472.1 |
| FUSE ms/op | 0.72 | 0.54 |
| Update meta ms/op | 0.71 | 0.48 |
| Put ms/op | 19.82 | 16.65 |
| Get ms/op | 2.83 | 2.79 |
| Delete ms/op | 1.97 | 1.09 |

Put / Get / Delete 均为 4256 / 4260 / 4256 次；Update meta 为 16044 / 16043。
后端两轮仍为 a84d，数据仍走 Immutable。Put 临时分配减少约 94.5%，总分配
减少约 39.4%，ReadReply 的所有权复制未删；这验证了分配优化，但 **不是**
驻留内存下降（本轮 Memory 反而稍高），也不是每项吞吐都改善。尤其大文件读
明显下降，不能隐藏；单对诊断样本和开发机噪声不足以认证端到端因果。
这两轮均开启 profiling，不计为新的 Omni / RADOS 成绩。

分配优化不改后端协议，但其后的全量 JuiceFS integration 和完整 adapter +
故障场景尚未执行；前面的 a84d 恢复门禁是未加此 buffer pool 的 adapter / SDK
组合，不能冒充完整最终版本所有门禁已跑完。下一轮应冻结两侧版本重新对照，
重点核验大文件读慢样本，并继续分解等待，不能仅靠扩大连接数或去掉 Flush。

本轮全部临时集群、测试客户端、网络及数据卷已清理。最终只剩六个用户原有
运行容器，宿主约 103 GiB 可用。没有新增镜像下载、没有全局 prune，也没有
提交 Git commit。
