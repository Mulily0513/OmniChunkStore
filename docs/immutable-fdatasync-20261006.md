# Immutable 设备同步优化：fdatasync（2026-10-06）

## 改动和安全边界

从阶段指标选择设备持久化等待作为本轮目标，使用成熟 liburing 的
`IORING_FSYNC_DATASYNC`，替换补丁中的完整 `fsync` 标志。
[liburing 文档](https://man7.org/linux/man-pages/man3/io_uring_prep_fsync.3.html)
说明该标志对应 `fdatasync`；
[Linux 文档](https://man7.org/linux/man-pages/man2/fsync.2.html)说明它仍同步数据及正确
读取所需的文件元数据，包括文件大小，不要求同步无关时间戳。
本地 Ceph `src/blk/kernel/KernelDevice.cc` 的 `flush()` 同样使用 `fdatasync()`；
这只是实现参考，不能代替 Omni 自身恢复验证。

Omni 的 BlobStore 状态、UUID、对象名和摘要属于设备文件内的数据，不是 inode
的访问时间戳。此次没有修改 PREPARE/PUBLISH/DELETE 顺序，没有跳过任何逻辑屏障：

数据写入 → 数据同步完成 → PREPARED 状态同步完成 → 三副本 PREPARE 确认
→ 三副本 PUBLISHED 状态同步完成 → 成功 ACK。

删除仍先持久化 tombstone，再回收 payload；摘要、幂等、冲突拒绝和 ID 不复用均保留。
同步失败仍通过原 SPDK 完成路径报告失败，不改成成功。

代码改动仅为 `cmake/patches/spdk-uring-flush.patch` 中的 fsync 标志及
`cmake/ApplySPDKPatch.cmake` 中的构建缓存升级/校验。没有改 JuiceFS 核心，
没有改 Go SDK 或 Immutable 协议。
构建脚本只升级已知旧语句，完整补丁反向检查失败则恢复原缓存文件并报错。

## 受控 A/B

冻结两个二进制，依次执行 B/A/B/A/B/A；每次使用全新集群且清理后才启动下一套。
A 为旧 fsync，B 为 datasync；恢复测试前已恢复 B，与当前源码匹配。

- A SHA-256：`a241598fa822febc9909b3cabc755e6f3aab878085046feb5171ba8ce3a74d1c`
- B SHA-256：`7ebfd26420846f5813604a75925489f9e910c47e8a2a3cc2c4cc8c13509e5015`

3 MON、3 OSD、Redis、1 JuiceFS 客户端；8 PG、3 副本、4 threads；
每线程 256 MiB 大文件、1000 个 128 KiB 小文件；
bench block 1 MiB、format block 4 MiB、compression none、cache-size 0；
每 OSD 24 GiB 稀疏文件。沿用已有镜像和依赖缓存，不拉取新镜像。
仍未清空系统页缓存，不是冷读；用户原有服务没有停掉，没有完全隔离噪声。

六轮均有 `juicefs-bench.success` 与 `[test] all suites passed`。
表内是三轮逐项中位数，ms/op 为平均耗时；变化为 B/A - 1。
吞吐增加更好、耗时下降更好。

| 项目 | A 旧 fsync | B datasync | 变化 |
| --- | ---: | ---: | --- |
| 大文件写 MiB/s | 336.69 | 345.56 | +2.6% |
| 大文件读 MiB/s | 1568.31 | 1572.25 | +0.3% |
| 小文件写 files/s | 312.3 | 408.9 | +30.9% |
| 小文件读 files/s | 2339.6 | 2552.8 | +9.1% |
| Stat files/s | 21898.1 | 19793.7 | -9.6% |
| FUSE ms/op | 0.83 | 0.64 | -22.9% |
| Update meta ms/op | 0.68 | 0.50 | -26.5% |
| Put object ms/op | 22.69 | 19.73 | -13.0% |
| Get object ms/op | 3.44 | 3.21 | -6.7% |
| Delete object ms/op | 9.22 | 2.16 | 操作数不等，仅诊断参考 |

小文件写入三对都改善（约 +60.2%、+27.3%、+41.5%），中位数增加约 31%。
但大文件读写提升很小，Stat 本轮下降约 10%，不能宣称整体优化完成。
Stat/FUSE/Update meta 包含 JuiceFS、Redis 和宿主机调度影响，并非纯后端指标。

每轮 Put 4256、Get 4260 operations；Cache 都是 0 operations，未测试。
Delete 为 A 4255/4183/4253，B 4256/4256/4256，来自异步清理，不作严格等负载排名。
因此涉及删除的总计数/均值也不是严格相同工作量。

## 阶段指标

每轮先按三个 OSD 的 sum/count 求加权均值，再取三轮中位数；单位 ms。
不是单请求 P99，也不能把并行副本或相互包含的阶段相加为端到端耗时。

| 阶段 | A | B |
| --- | ---: | ---: |
| storage:device_flush | 1.576 | 0.606 |
| storage:durable_flush | 3.084 | 1.342 |
| immutable_prepare:data_write | 3.187 | 3.244 |
| immutable_prepare:data_flush | 5.031 | 4.027 |
| immutable_prepare:record_flush | 2.403 | 1.224 |

物理 device_flush 均值的中位数下降约 61.5%，逻辑 durable_flush 等待下降约 56.5%；
data_write 基本没有改善，后续仍需细分初始对象元数据同步与数据 I/O。
物理 flush 数 B 反而更多：没有用减少安全屏障换取本轮收益。

| 组 | A run-id | B run-id |
| --- | --- | --- |
| 1 | 20261006-091044-3054 | 20261006-090923-2027 |
| 2 | 20261006-091337-5131 | 20261006-091211-4096 |
| 3 | 20261006-091630-7221 | 20261006-091505-6212 |

原始日志 `tests/results/<run-id>/test-suite.log`；
阶段指标同目录 `performance-summary.txt`、`metrics-series/`。

| 项目 | A 三轮 | B 三轮 |
| --- | --- | --- |
| 大文件写 MiB/s | 409.24 / 336.69 / 224.83 | 392.38 / 345.56 / 298.41 |
| 大文件读 MiB/s | 1929.38 / 1568.31 / 1240.3 | 1926.29 / 1504.91 / 1572.25 |
| 小文件写 files/s | 312.3 / 321.1 / 260.9 | 500.3 / 408.9 / 369.3 |
| 小文件读 files/s | 2534.9 / 2339.6 / 1682.4 | 2697.6 / 2485.2 / 2552.8 |
| Stat files/s | 22557.9 / 21898.1 / 15042 | 19965.3 / 17715.7 / 19793.7 |
| FUSE ms/op | 0.8 / 0.83 / 1.06 | 0.54 / 0.64 / 0.72 |
| Update meta ms/op | 0.58 / 0.68 / 0.84 | 0.47 / 0.5 / 0.5 |
| Put object ms/op | 20.34 / 22.69 / 31.24 | 16.34 / 19.73 / 22.64 |
| Get object ms/op | 2.69 / 3.44 / 4.26 | 2.68 / 3.21 / 3.5 |
| Delete object ms/op | 5.9 / 10.54 / 9.22 | 1.03 / 2.16 / 2.63 |

## 验证

- 增量编译 ChunkServer；`test_flush_batcher`、`test_immutable`、`test_pg_boundary`
  均通过。这些定向单测不等于完整 PG/集成测试。
- 补丁从干净 SPDK 源码应用、现有旧补丁升级、重复执行均通过；
  干净和升级路径的最终 bdev_uring.c SHA-256 相同。
- 故意修改临时测试缓存的 flush 语句后，脚本拒绝升级且恢复原文件；预期失败验证通过。
- 下列真实故障测试均为 B、8 PG、3 副本、90 秒流量、恢复后 30 秒连续健康检查。

| 故障 | run-id | 历史数 | 验证结果 |
| --- | --- | ---: | --- |
| OSD1 SIGKILL，原卷重启 | 20261006-091827-8555 | 3139 | 通过；Put 1314、Read 657、Delete 165、冲突拒绝 657、删除后重建拒绝 165、删除后 Stat 不存在 165；unknown 16，mismatch 0 |
| OSD1 网络隔离 10 秒，原 IP 恢复 | 20261006-092056-9283 | 2891 | 通过；Put 1210、Read 605、Delete 151、冲突拒绝 605、删除后重建拒绝 151、删除后 Stat 不存在 151；unknown 18，mismatch 0 |

校验器不会补写缺失的已确认 Chunk；只允许用历史相同数据解决未确认 Put。
这两项结果不能覆盖 VM 断电、磁盘损坏/写满、全部故障矩阵和最终全量集成测试。
不得把它们当作“全部恢复语义已证明”或“性能已全面超过 RADOS”。

## 后续 RADOS 对比与清理

B 版本随后与 RADOS 各执行三轮交替 bench，全部通过。
完整中位数、原始样本和对比限制见
[09:23–09:34 同版本对比](juicefs-benchmark-comparison-20261006-0923.md)。
该对比显示整体仍有差距，不能拿此前 A/B 的较高吞吐替换后续对比里的 B 样本。

按本记录的六个 A/B、两个恢复测试及后续六个性能测试 project 精确标签检查，
没有遗留容器、数据卷或网络。用户原有服务与共享缓存保留。
宿主机最终约 107 GiB 可用；Docker 卷 69 个 / 78.22 GB，
BuildKit 3.338 GB，镜像 33 个 / 17.48 GB，没有构建缓存和镜像增长。
