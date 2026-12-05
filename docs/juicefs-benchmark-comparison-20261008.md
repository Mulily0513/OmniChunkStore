# JuiceFS Immutable / RADOS 对照（2026-10-08）

## 方法与版本

通过现有 `make performance` / `make performance-rados` 入口交替执行三组，
六轮均有 `juicefs-bench.success` 和 `[test] all suites passed`，每轮清理
临时容器、网络、数据卷后才启动下一轮。没有拉取或重建 Docker 镜像。

两侧运行时均为 3 MON、3 OSD、1 Redis、1 JuiceFS 客户端；8 PG、3 副本。
4 threads，每线程 256 MiB 大文件、1000 个 128 KiB 小文件；bench block
1 MiB、format block 4 MiB、compression none、cache-size 0。
Omni 每 OSD 24 GiB 稀疏设备、一个 Reactor。OSD 固定完整副本组全部
持久化才返回写成功；未削减数据 Flush、PREPARED/PUBLISHED 元数据屏障或校验。

测试二进制 SHA-256：
`f51d1964d83c418002679634fbc14bf324b296155b8267923770fc772f91709e`。
这是容量错误分类修复、撤回无效 worker affinity 实验后的重新编译版本。
不混用此前 B/C/D/E 的性能数字；实验记录见
[io_uring 调度实验](immutable-iowq-experiment-20261008.md)。

| 顺序 | Immutable run-id | RADOS run-id |
| --- | --- | --- |
| 第一组 | 20261008-003306-82677 | 20261008-003436-83796 |
| 第二组 | 20261008-003529-84272 | 20261008-003653-85572 |
| 第三组 | 20261008-003747-85969 | 20261008-003907-86930 |

## 三轮中位数

吞吐越大越好；ms/op 是 bench 平均耗时，不是 P99。

| 项目 | Immutable | RADOS | 结果 |
| --- | ---: | ---: | --- |
| 大文件写 MiB/s | 357.40 | 345.11 | Omni 吞吐高 3.6% |
| 大文件读 MiB/s | 1467.01 | 2751.63 | RADOS 吞吐 1.88× |
| 小文件写 files/s | 484.0 | 794.4 | RADOS 吞吐 1.64× |
| 小文件读 files/s | 2428.7 | 3329.7 | RADOS 吞吐 1.37× |
| Stat files/s | 17983.2 | 27183.5 | RADOS 吞吐 1.51× |
| FUSE ms/op | 0.55 | 0.39 | Omni 耗时 1.41× |
| Update meta ms/op | 0.51 | 0.39 | Omni 耗时 1.31× |
| Put object ms/op | 17.50 | 15.77 | Omni 耗时 1.11× |
| Get object ms/op | 3.27 | 1.78 | Omni 耗时 1.84× |
| Delete object ms/op | 1.27 | 2.00 | 计数不等，仅诊断参考 |
| Cache 写/读 | 0 operations | 0 operations | 未测试，不排名 |

**尚未全面超过 RADOS。** 大文件写三轮波动很大，3.6% 的中位数优势不能
解释为有统计显著性的稳定优势；也不能只挑 Omni 第三轮的 506.17 MiB/s。
每轮两边 Put 均 4256、Get 均 4260、Update meta 均 16043 次。
Delete：Omni 4256/4256/4256，RADOS 4241/4256/4215，不能严谨宣称
Delete 已超过 RADOS。FUSE 操作数也略有变化，作为端到端诊断指标。

## 原始值

| 项目 | Immutable 三轮 | RADOS 三轮 |
| --- | --- | --- |
| Write big file | 297.67 / 357.4 / 506.17 | 338.18 / 345.11 / 380.03 |
| Read big file | 1159.96 / 1467.01 / 1744.44 | 2221.4 / 2751.63 / 2833.96 |
| Write small file | 378.3 / 484 / 550.1 | 511.6 / 856.1 / 794.4 |
| Read small file | 1584.7 / 2499.8 / 2428.7 | 2235.8 / 3332.1 / 3329.7 |
| Stat file | 14618.1 / 20228.2 / 17983.2 | 26989.7 / 28701.6 / 27183.5 |
| FUSE operation | 0.73 / 0.55 / 0.48 | 0.53 / 0.37 / 0.39 |
| Update meta | 0.63 / 0.51 / 0.45 | 0.47 / 0.37 / 0.39 |
| Put object | 21.55 / 17.5 / 13.2 | 18.42 / 15.77 / 14.65 |
| Get object | 4.52 / 3.04 / 3.27 | 2.35 / 1.78 / 1.7 |
| Delete object | 1.55 / 1.27 / 1 | 3.94 / 1.65 / 2 |
| Write into cache | 0 / 0 / 0 | 0 / 0 / 0 |
| Read from cache | 0 / 0 / 0 | 0 / 0 / 0 |

## 比较边界与观测结论

- 两套 JuiceFS 客户端镜像都是 ARM64；Ceph 服务镜像为 AMD64，日志确认
  Pacific 16.2.15、FileStore。Omni 为原生 ARM64、SPDK io_uring。这是
  当前开发环境基线，不是同架构现代 BlueStore 的生产比较。
- `SKIP_DROP_CACHES=true`，没有清空宿主页缓存；JuiceFS cache-size 0
  不代表 OSD/内核没有缓存，读取不是冷盘测试。
- 同一 Docker Desktop VM，不是三台物理机器；未统一每个进程的 CPU/
  内存上限，原有用户后台服务保留。容器拓扑对齐不等于所有资源完全等价。
- Ceph `size=3,min_size=2`；Omni 成功写要求全部固定副本持久化，本次
  健康集群比较不能证明两侧故障可用性契约相同。
- Stat/FUSE/Update meta 还包含 JuiceFS、Redis、调度开销，不是后端 API
  的独立性能，不能通过改 JuiceFS 核心或放宽一致性来强行追求表内胜出。
- 原始日志为 `tests/results/<run-id>/test-suite.log`；Omni 阶段指标在
  `performance-summary.txt`、`metrics-series/`。这组六轮未启用 SDK 阶段
  指标，不能宣称已覆盖完整客户端分段。随后适配层已接入可选 SDK
  Registerer 并完成诊断与 4/16 连接实验，见
  [客户端连接池记录](immutable-sdk-pool-20261008.md)；诊断样本不混入此表。
  CPU/allocs 诊断另有 profile，不混入基线。
  后续 [regular-file I/O](immutable-file-io-experiment-20261008.md) 和
  [Flush 计时窗口](immutable-flush-window-experiment-20261008.md) 候选均未
  证明端到端收益，已撤回；这些诊断不修改本表的三组对照结果。
- 前两轮 OSD 混合读 backend_io 均值约 0.94–1.63 ms，checksum 约
  0.18–0.24 ms，response_copy 约 0.03–0.06 ms；数据持久化等待均值
  约 3.14–4.42 ms，底层单次 device_flush 约 0.43–0.56 ms。
  这些是混合负载、包含排队的区间，不可相加当成完整请求耗时，也不足以
  将全部差距归因于某一项。下一步优先拆分 I/O/Flush 排队与完成调度，
  而不是删除 SHA-256 或跳过持久化确认。

## 资源与正确性门槛

六轮项目资源均已清理，结束时宿主约 104 GiB 可用；BuildKit 缓存约
3.338 GB，镜像数 33，与开始一致。未删除用户数据或共享依赖缓存。
容量错误修复此前的进程 SIGKILL、网络隔离与真实 ENOSPC 验证见
[容量拒绝与恢复记录](immutable-capacity-rejection-20261008.md)。
本次没有执行全量 integration，也没有以 benchmark 通过替代故障恢复验证。

重新编译后的上述 SHA-256 二进制另行通过真实容量回归
`20261008-004144-87465`：1 PG、3 副本、每 OSD 1 GiB，实际 ENOSPC；
236 个已确认成功的 Chunk 和一个墓碑，在全部三 OSD SIGKILL、原卷重启后
逐个校验通过。16 个新 ID 被安全拒绝且没有误报 ErrDeleted。该临时集群
也已清理。三项针对性单元（immutable、object_xattr、flush_batcher）通过；
这不等于全量 unit/integration 或 VM 掉电矩阵已通过。
