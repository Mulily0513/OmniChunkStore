# JuiceFS Immutable / RADOS 同版本对比（2026-10-06 09:23–09:34）

> 历史记录：本文基准使用固定 Primary 版本，不代表当前 [Immutable V1](architecture/immutable-replication.md) 的性能。

## 结论

两侧各三次 bench，共六次，全部成功；这里使用逐指标三轮中位数。
当前 Immutable 尚未全面超过 RADOS：大文件写入中位数低约 10.6%，
RADOS 的大文件读、小文件写、小文件读分别为 Immutable 的约 1.75、1.70、1.62 倍。
单轮大文件写入有明显波动，不能把最快一轮 307.52 MiB/s 当作稳定优势。
Delete 的操作数不完全相同，仅保留诊断值；Cache 两项均未执行。

这是 fdatasync 版本 B 与 RADOS 的直接对比，不把早先 fsync 版本 A 的结果混入。
此前 A/B 的性能提升与恢复验证见
[fdatasync 优化记录](immutable-fdatasync-20261006.md)；
那个 A/B 可用于判断该优化，但不能拿不同时间段的中位数拼成当前对比。

## 配置及解释边界

- 两侧均为 3 MON、3 OSD、Redis 元数据、1 JuiceFS 客户端，bench 阶段共 8 个容器；
  初始化容器不计入。每轮全新数据卷，顺序执行，清理后再启动下一套。
- 8 PG、3 副本、4 threads；每线程 256 MiB 大文件、1000 个 128 KiB 小文件。
  共约 1 GiB 大文件数据和 4000 个小文件。
- bench block 1 MiB、format block 4 MiB、compression none、cache-size 0。
  Omni 为 Immutable Pool，PutChunk/ReadChunk 不走 Multi-Raft；每 OSD 24 GiB 稀疏设备。
- 使用现有镜像和依赖缓存，没有拉取或构建新镜像；JuiceFS 客户端仍由脚本构建。
  原生 ChunkServer 冻结为下述 B 二进制，六轮期间未更改。
- Omni 为 ARM64、SPDK io_uring；当前 Ceph 为 Pacific 16.2.15、x86_64/FileStore，
  在 ARM64 宿主机运行；两侧 JuiceFS 客户端为 ARM64。
  这不是与现代 Ceph BlueStore 的最终产品性能结论。
- 同一 Docker Desktop 宿主机，不是三个独立物理节点；未配置完全一致的 CPU/内存
  限额。Omni 默认每 OSD 一个 SPDK Reactor，Ceph 有自己的多线程组织。
  用户原有后台服务未关闭，桌面负载没有完全隔离。
- 未清空系统页缓存，不是冷读；关闭 JuiceFS 块缓存不等于关闭所有缓存。
  因此拓扑和负载对齐不代表底层 I/O 路径、资源预算完全等价。
- Immutable 固定 Primary/all-members 策略与 Ceph 的故障可用性也不等价。
  本轮没有削弱三副本持久化 ACK、摘要验证或 tombstone。
- Stat/FUSE/Update meta 包含 JuiceFS、Redis 和宿主机调度影响，不能全部归因于后端。
  ms/op 是 bench 平均耗时，不是 P95/P99。

ChunkServer SHA-256：
`7ebfd26420846f5813604a75925489f9e910c47e8a2a3cc2c4cc8c13509e5015`；
CMake Build Type 为 Release。

## 三轮中位数

| 项目 | Immutable | RADOS | 比较 |
| --- | ---: | ---: | --- |
| 大文件写 MiB/s | 190.08 | 212.71 | RADOS 吞吐 1.12 倍 |
| 大文件读 MiB/s | 1088.74 | 1902.70 | RADOS 吞吐 1.75 倍 |
| 小文件写 files/s | 313.2 | 531.1 | RADOS 吞吐 1.70 倍 |
| 小文件读 files/s | 1490.9 | 2414.0 | RADOS 吞吐 1.62 倍 |
| Stat files/s | 12509.7 | 28726.3 | RADOS 吞吐 2.30 倍 |
| FUSE ms/op | 0.96 | 0.61 | Immutable 平均耗时 1.57 倍 |
| Update meta ms/op | 0.68 | 0.50 | Immutable 平均耗时 1.36 倍 |
| Put object ms/op | 32.75 | 26.33 | Immutable 平均耗时 1.24 倍 |
| Get object ms/op | 4.96 | 2.99 | Immutable 平均耗时 1.66 倍 |
| Delete object ms/op | 2.02 | 3.31 | 操作数不等，仅作参考 |

每轮 Put 4256、Get 4260 operations。
Delete 为 Immutable 4256/4256/4256、RADOS 4256/3990/4149；
它来自异步清理统计，不是独立、等工作量的删除 benchmark。
Cache 读写均为 0 operations，0.00 ms/op 不是通过或优势。

## 原始结果与波动

三组按 RADOS → Immutable 交替执行；首组两侧启动时间间隔约四分钟，
其余两组连续启动。没有择优剔除任何一轮。

| 组 | Immutable run-id | RADOS run-id |
| --- | --- | --- |
| 1 | 20261006-092743-10918 | 20261006-092347-10103 |
| 2 | 20261006-093013-12640 | 20261006-092919-12147 |
| 3 | 20261006-093241-14289 | 20261006-093148-13825 |

每个目录 `tests/results/<run-id>/test-suite.log` 包含完整 bench 表，
`juicefs-bench.success` 及 `test.log` 的 `[test] all suites passed` 均已检查。
Omni 同目录包含 `metrics-series/`、`performance-summary.txt`。

| 项目 | Immutable 三轮 | RADOS 三轮 |
| --- | --- | --- |
| 大文件写 MiB/s | 172.92 / 190.08 / 307.52 | 142.53 / 299.46 / 212.71 |
| 大文件读 MiB/s | 821.41 / 1088.74 / 1227.24 | 1902.7 / 1918.37 / 1877.05 |
| 小文件写 files/s | 313.2 / 297.7 / 317.3 | 531.1 / 488.6 / 556.5 |
| 小文件读 files/s | 1832 / 1490.9 / 1475.8 | 2584 / 1768 / 2414 |
| Stat files/s | 12450.5 / 12509.7 / 14623.3 | 28726.3 / 28349 / 30720 |
| FUSE ms/op | 0.97 / 0.96 / 0.82 | 0.76 / 0.61 / 0.61 |
| Update meta ms/op | 0.66 / 0.7 / 0.68 | 0.5 / 0.47 / 0.51 |
| Put object ms/op | 34.8 / 32.75 / 22.56 | 38.16 / 20.9 / 26.33 |
| Get object ms/op | 6.15 / 4.96 / 4.59 | 2.99 / 3.12 / 2.76 |
| Delete object ms/op | 1.78 / 2.02 / 2.04 | 3.35 / 3.31 / 2.73 |

同一 Immutable 二进制的大文件写入为 172.92–307.52 MiB/s，
RADOS 为 142.53–299.46 MiB/s；样本少、波动大，接近的项目不能据此做精确排名。
本轮未复测旧 A 版本，因此不能用本轮 B 与之前 A 的差异判定 fdatasync 的因果效果。

## 观测结果与下一步

每轮先按三个 OSD 的 sum/count 求加权均值，再取三轮中位数，单位 ms。
这些阶段有嵌套、并行和不同样本集合，不可相加为端到端请求耗时。

| 阶段 | 均值的三轮中位数 ms |
| --- | ---: |
| immutable_prepare:data_write | 3.863 |
| write:backend_io | 2.380 |
| immutable_prepare:data_flush | 7.535 |
| immutable_prepare:record_sync | 0.368 |
| immutable_prepare:record_flush | 1.436 |
| storage:device_flush | 0.782 |
| storage:durable_flush | 2.067 |
| read:backend_io | 1.685 |
| read:checksum | 0.221 |

数据写入与数据同步等待仍值得优先定位；TCP 序列化和 checksum 不是本轮观察到的
最大均值。现有 data_write 包含初始对象名元数据同步，backend_io 主要记录实际数据
I/O；初始命名同步尚无独立阶段计时，不能只凭两个总均值之差证明其占比。
下一步先补这一条观测路径，再决定是否调整创建流程；不得未经恢复验证移除屏障。
本次 bench 成功不替代全量集成、断电恢复或全部故障矩阵。

## 复现

```sh
OMNISTORE_TEST_BUILD=0 OMNISTORE_TEST_BUILD_IMAGES=0 \
OMNISTORE_PERF_OSD_DISK_SIZE=24G \
OMNISTORE_PERF_BIG_FILE_SIZE=256M \
OMNISTORE_PERF_SMALL_FILE_COUNT=1000 make performance

OMNISTORE_TEST_BUILD=0 OMNISTORE_TEST_BUILD_IMAGES=0 \
OMNISTORE_PERF_BIG_FILE_SIZE=256M \
OMNISTORE_PERF_SMALL_FILE_COUNT=1000 make performance-rados
```

跳过原生构建要求已有二进制与当前源码对应；源码变更后必须先构建。
本轮没有修改性能测试负载、JuiceFS 核心或业务协议。

## 资源清理

按六个精确 Compose project 标签检查，测试容器、数据卷和网络均无遗留。
同样检查本轮优化 A/B 的六个 project 与两个恢复测试 project，全部无遗留。
保留用户原有服务、共享缓存和结果证据。
最终宿主机约 107 GiB 可用；Docker 镜像 33 个 / 17.48 GB，
卷 69 个 / 78.22 GB，BuildKit 缓存 3.338 GB，未发生镜像/构建缓存增长。

