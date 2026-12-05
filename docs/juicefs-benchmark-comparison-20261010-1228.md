# JuiceFS Immutable Pool / RADOS 对照复测（2026-10-10）

## 执行范围

顺序执行根目录 `make performance-rados`、`make performance`，各一轮。
两个完整 bench 都通过、success marker 均存在、批处理退出码 0。
每轮新建独立集群与 Redis，前一轮清理后才启动下一轮；结束后确认两个
项目的容器和临时数据卷均不存在，只保留原有共享构建缓存。

这是一组新代码的单次对照，不是统计显著性结论，也不把它与旧二进制
样本合并计算中位数。此前各三轮交错对照见
[2026-10-09 对照](juicefs-benchmark-comparison-20261009-1413.md)。

## 同参数配置

- 两边各 3 Monitor/MON、3 OSD、1 Redis、1 JuiceFS 客户端，共 8 个运行容器。
- 两边 8 PG、3 副本；Redis 7 Alpine/AOF，全新卷。
- 同一旁边 JuiceFS 源码；Omni 使用 PutChunk + Immutable Pool，不走 WriteAt/Multi-Raft 数据路径。
- 4 threads；每线程 256 MiB 大文件、1000 个 128 KiB 小文件。
- format block 4 MiB、bench block 1 MiB、compression none、trash-days 0。
- JuiceFS cache-size 0、禁用 writeback/prefetch；Cache 读写计数为 0。
- Omni：SPDK io_uring，1 Reactor/OSD、SDK 共享 4 连接/OSD、24 GiB 稀疏盘/OSD。
- SDK metrics/pprof 关闭；C++ 常驻指标、运行期采样、原生 SPDK before/after 保留。
- 使用现有本地镜像和二进制，不重建或拉取镜像。磁盘最低约 94 GiB，清理后约 99 GiB。

Run ID：

- RADOS：`20261010-122829-88632`，[原始输出](../tests/results/20261010-122829-88632/test-suite.log)。
- Omni：`20261010-122921-89097`，[原始输出](../tests/results/20261010-122921-89097/test-suite.log)。

## 全部结果

吞吐越大越好，延迟越小越好；下面倍数只是本次两个观测值之比。

| 项目 | Omni Immutable | Ceph RADOS | 本轮观察 |
| --- | ---: | ---: | --- |
| 大文件写入 | 393.86 MiB/s | 343.65 MiB/s | Omni 吞吐高 14.6% |
| 大文件读取 | 1033.43 MiB/s | 2221.72 MiB/s | RADOS 吞吐 2.15× |
| 小文件写入 | 522.3 files/s | 499.3 files/s | Omni 吞吐高 4.6%，差距较小 |
| 小文件读取 | 2273.5 files/s | 2670.6 files/s | RADOS 吞吐 1.17× |
| Stat | 18934.2 files/s | 29081.0 files/s | RADOS 吞吐 1.54× |
| FUSE | 0.52 ms/op | 0.55 ms/op | Omni 延迟低 5.5% |
| Update meta | 0.48 ms/op | 0.55 ms/op | Omni 延迟低 12.7% |
| Put Object | 15.77 ms/op | 18.20 ms/op | Omni 延迟低 13.4% |
| Get Object | 3.33 ms/op | 2.45 ms/op | Omni 延迟高 35.9% |
| Delete Object | 1.17 ms/op | 4.58 ms/op | 计数不等，不据此宣称性能倍数 |
| Cache 写入 | 未测 | 未测 | 两边 0 operations |
| Cache 读取 | 未测 | 未测 | 两边 0 operations |

| 计数 / 客户端资源 | Omni | RADOS |
| --- | ---: | ---: |
| FUSE operations | 80825 | 80459 |
| Update meta operations | 16043 | 16043 |
| Put operations | 4256 | 4256 |
| Get operations | 4260 | 4260 |
| Delete operations | 4256 | 4218 |
| bench 用时（不含建群/编译） | 17.2 s | 16.4 s |
| JuiceFS CPU（bench 输出，非集群 CPU） | 71.4% | 66.8% |
| JuiceFS Memory（bench 输出，非集群内存） | 180.4 MiB | 771.2 MiB |

Put/Get/Delete 是整次 bench 的直方图差分均值，不是独立固定大小的操作
压测。Delete 的异步清理/采样时点导致计数不足，不能当成等工作量对照。
Stat/FUSE/meta 涉及 JuiceFS、Redis、内核和调度，不能直接归因于 ChunkServer。

## 观测证据和下一步方向

三 OSD 的大对象指标按 sum/count 汇总（不是平均各节点均值）：

| 服务端阶段 | 加权均值 ms | 次数 |
| --- | ---: | ---: |
| backend_io | 9.189465 | 260 |
| buffer_allocate | 0.004665 | 260 |
| checksum | 3.454442 | 260 |
| response_copy | 0.781688 | 256 |
| TCP response_serialize | 0.805444 | 252 |

前四项 size_class=le_4m；TCP 使用编码后 body 大小，因此完整 4 MiB 响应
为 gt_4m。不同阶段的请求样本/计量边界不同，不能简单相加为单个请求总耗时。
backend_io 含完成等待，不是纯磁盘服务时间。这些指标指出后端读取、完整
SHA-256、返回复制与序列化值得继续剖析，并不证明其各自对端到端差距的因果比例。

已经否决“双 Reactor 就更快”的假设，见
[四轮 Reactor 配置筛查](spdk-two-reactor-startup-20261010.md)。下一项候选是
借助原生 Protobuf ZeroCopyOutputStream/CodedOutputStream 的 aliasing 和系统
scatter/gather 去除大响应的冗余序列化复制；本报告时尚未实现，不宣称收益。
不取消 checksum、Flush 或全固定副本 ACK。

## 版本、正确性门禁和比较限制

- Omni HEAD：`ed31226e4d998c86664d994c08e5c93e30a58491`，工作区含未提交修改。
- 当前 ChunkServer：`f037be70ea0e23b166eafee6bb72f4a64b67cc42a1e1826d57bd525e9c7c51e5`。
- JuiceFS HEAD：`89a55021224e99a7344a7699b3e2825497270f27`，工作区含未提交修改。
- JuiceFS adapter：`67566d9278ba98cf133f2bce699272ca3636b2c6bacf8a591625e0724fa125f6`。
- Omni/RADOS 客户端镜像分别为 `2d3055399f8e` / `bebec1909afa`（ARM64）。
- RADOS 实际 Ceph 16.2.15 Pacific、FileStore（本轮从 OSD 本地 type 再次确认），
  服务端 AMD64 跨架构运行；Omni 为 ARM64/SPDK/O_DIRECT/io_uring。
- 同一 ARM64 Docker VM，11 vCPU、约 23.43 GiB 内存，未设置统一 CPU/内存配额，
  未停止 6 个用户容器。不是三个物理故障域，不是标准 BlueStore 生产基准。
- SKIP_DROP_CACHES=true，没有清空 OS/Ceph/宿主缓存。JuiceFS cache-size 0
  不等于冷盘读取；FileStore 与 O_DIRECT 的缓存路径不同。
- Omni 保留全固定副本 durable ACK；Ceph size=3/min_size=2，故障可用性不同。

本次比较前修复了 TCP 失败回调持锁重入的 Reactor 自锁，并完整通过
`make integration-omnistore`：8 PG SDK、缺副本安全拒写、全 OSD 崩溃恢复、
真实 ENOSPC 后 236 个 ACK/墓碑恢复及双 Reactor 负向启动测试。
详见 [故障修复记录](tcp-failure-callback-deadlock-20261010.md)。
该修复针对故障路径，不能据单次健康 benchmark 的涨跌声称其带来性能收益。
最终完整 JuiceFS 集成门禁及全面超过 RADOS 的目标仍未完成。
