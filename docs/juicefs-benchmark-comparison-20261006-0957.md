# JuiceFS：Immutable 与 RADOS 最新参照（2026-10-06 09:57–10:09）

## 版本与执行

Omni 为初始对象元数据合并到 PREPARED 的候选实现，二进制 SHA-256：
`828e9ebca6e46bed9e6d2205b6ae248bd436898335e6539bf385f464c38f9667`。
改动的测量依据、旧/新版本受控 A/B 和恢复检查见
[元数据合并记录](immutable-metadata-batching-20261006.md)。

这里使用该 B 二进制的三个成功样本，再执行三轮新的 RADOS 样本。
它们同配置、时间相近，但不是 B/RADOS 逐对交替；宿主机状态可能漂移。
不能用本文的跨后端差异替代 A/B 中改动前后的差异，不能宣称因果全部
来自本轮代码，也不混用此前更快或更慢的历史样本。

两边运行时均 3 MON、3 OSD、Redis、1 JuiceFS 客户端，8 PG、3 副本；
4 threads，每线程 256 MiB 大文件、1000 个 128 KiB 小文件，
bench block 1 MiB、format block 4 MiB，compression none、cache-size 0。
每轮 fresh volumes，清理后才启动下一轮；沿用既有镜像，无拉取/镜像构建。
Omni 每 OSD 24 GiB 稀疏设备文件、一个 Reactor。

| 后端 | run-id |
| --- | --- |
| Immutable | 20261006-095740-20899 |
| Immutable | 20261006-100024-23175 |
| Immutable | 20261006-100306-25058 |
| RADOS | 20261006-100653-27280 |
| RADOS | 20261006-100758-27736 |
| RADOS | 20261006-100853-28191 |

上述六轮均有 `juicefs-bench.success` 与 `[test] all suites passed`。

## 结果

逐项取三轮中位数。ms/op 为 JuiceFS bench 平均耗时，不是 P99。

| 项目 | Immutable | RADOS | 参照 |
| --- | ---: | ---: | --- |
| 大文件写 MiB/s | 431.95 | 324.91 | Omni 1.33× 吞吐更高 |
| 大文件读 MiB/s | 1519.32 | 2614.07 | RADOS 1.72× 吞吐更高 |
| 小文件写 files/s | 515.2 | 668.1 | RADOS 1.30× 吞吐更高 |
| 小文件读 files/s | 2546.5 | 3297 | RADOS 1.29× 吞吐更高 |
| Stat files/s | 20188.3 | 27695.1 | RADOS 1.37× 吞吐更高 |
| FUSE ms/op | 0.52 | 0.45 | RADOS 1.16× 耗时更低 |
| Update meta ms/op | 0.47 | 0.42 | RADOS 1.12× 耗时更低 |
| Put object ms/op | 15.59 | 17.23 | Omni 1.11× 耗时更低 |
| Get object ms/op | 3.11 | 2.19 | RADOS 1.42× 耗时更低 |
| Delete object ms/op | 1.04 | 2.06 | 计数不等，只作诊断 |

当前样本大文件写、Put 平均耗时优于这套 RADOS 配置；大文件读、小文件
读写、Stat、FUSE 和元数据仍落后，目标尚未达成。
Delete 每轮 Immutable 都为 4256 operations，RADOS 为 4256/4248/4256，
不是严格等工作量排名。两边 Cache 都是 0 operations，未测试，不能算
缓存读写跑通或性能相同。

每轮两边 Put 均 4256、Get 均 4260 operations。
原始日志为 `tests/results/<run-id>/test-suite.log`，Omni 阶段指标在同目录
`performance-summary.txt` 和 `metrics-series/`。

## 原始样本

| 项目 | Immutable 三轮 | RADOS 三轮 |
| --- | --- | --- |
| 大文件写 MiB/s | 355.95 / 431.95 / 461.52 | 342.61 / 322.87 / 324.91 |
| 大文件读 MiB/s | 1519.32 / 1487.89 / 1957.89 | 2674.96 / 2569 / 2614.07 |
| 小文件写 files/s | 545.9 / 470.6 / 515.2 | 668.1 / 816.8 / 535.5 |
| 小文件读 files/s | 2588.5 / 2546.5 / 2502.1 | 3322.7 / 3297 / 2438.4 |
| Stat files/s | 22436.7 / 20188.3 / 19615.7 | 27130.3 / 27695.1 / 28369.5 |
| FUSE ms/op | 0.52 / 0.54 / 0.5 | 0.45 / 0.41 / 0.55 |
| Update meta ms/op | 0.49 / 0.47 / 0.47 | 0.42 / 0.41 / 0.42 |
| Put object ms/op | 17.03 / 15.59 / 14.43 | 17.23 / 17.05 / 19.21 |
| Get object ms/op | 3.11 / 3.25 / 2.39 | 1.81 / 2.19 / 2.37 |
| Delete object ms/op | 1.2 / 1.04 / 1.03 | 2.61 / 2.06 / 1.65 |

## 比较边界

- 没有清空宿主机系统页缓存（`SKIP_DROP_CACHES=true`），不是冷读基线。
- 当前 Ceph 为 Pacific 16.2.15、amd64 镜像、FileStore；Omni 为 ARM64
  SPDK/io_uring。这是既有实验环境，不是同架构的现代 BlueStore 生产比较。
  版本/架构分别可在 compose 日志、镜像 inspect 与部署文件核对。
- OSD 的线程模型和完全相同 CPU/内存限制没有对齐；用户原有后台服务保留。
  3 个容器不等于 3 台独立机器。
- Ceph pool `size=3,min_size=2`；Omni Immutable 成功写要求完整固定副本组
  全部持久化确认。本次健康集群性能测量没有验证两边故障可用性相同。
- Stat/FUSE/Update meta 包含 JuiceFS、Redis 和调度开销，不是 Omni 后端
  独立 API 的纯性能，不能通过修改 JuiceFS 核心绕过语义来追求表内胜出。
- 全量 integration、VM 掉电与完整故障矩阵仍需最终验证。

## 后续版本与恢复门槛

本表的 B 候选后来在高频容量耗尽场景遇到错误分类 bug，并非所有故障
测试都通过。已修正副本拒绝误报 Chunk 墓碑的问题；C 版本的针对性单元、
8 PG 进程/网络恢复、真实 ENOSPC/全部 OSD 崩溃校验已通过。详见
[容量错误与验证记录](immutable-capacity-rejection-20261008.md)。本表不更新
成 C 的数字；后续性能改动仍需新的受控对照和恢复检查。
