# JuiceFS Immutable / RADOS 六轮对照（2026-10-11 22:48）

## 结论

依次执行 RADOS → 原版 D → 唤醒候选 I3-safe → I3-safe → D → RADOS，
六轮官方 bench 全部通过并清理其临时集群。**当前仍未全面超过 RADOS。**
候选小写低 83.1%、大写低 29.7%、Put 延迟高 175.7%，已全部撤回；
不能把隔离小读的收益当作整体优化。见 [唤醒实验与阶段证据](immutable-spdk-wakeup-experiment-20261011.md)。

## 同窗口两轮算术均值

吞吐越高越好，延迟越低越好。两次样本不足以证明统计显著性。

| 官方 bench 项目 | 保留的 Omni D | RADOS | 已撤回的 I3-safe |
| --- | ---: | ---: | ---: |
| 大文件写 MiB/s | 410.06 | 244.39 | 288.22 |
| 大文件读 MiB/s | 2027.30 | 2228.21 | 2124.59 |
| 小文件写 files/s | 489.15 | 515.85 | 82.85 |
| 小文件读 files/s | 2635.80 | 2945.30 | 2816.95 |
| Stat files/s | 18762.45 | 29501.00 | 24352.25 |
| FUSE operation ms/op | 0.505 | 0.660 | 2.305 |
| Update meta ms/op | 0.540 | 0.465 | 0.280 |
| Put Object ms/op | 26.020 | 43.180 | 71.735 |
| Get Object ms/op | 3.045 | 4.010 | 3.690 |
| Delete Object ms/op | 1.635 | 5.070 | 17.655 |
| JuiceFS Cache 写 / 读 | 0 次 | 0 次 | 0 次 |

Delete 为异步清理阶段，各轮次数不同，只能参考，不能排名。缓存关闭，
Cache 未覆盖，不判胜负。Put/Get 混合大小对象和多个阶段，并非独立对象
benchmark，不能用其均值代替每项文件读写吞吐。

D 相比本窗口 RADOS：大读低 9.0%、小写低 5.2%、小读低 10.5%、Stat
低 36.4%，元数据更新延迟高 16.1%。大写高 67.8%，但 RADOS 大写两次
波动很大，不能将该比例视为稳定优势。未删除低分或拼接之前窗口的高分。

## 全部原始样本

| 顺序 | run-id | 大写 MiB/s | 大读 MiB/s | 小写 files/s | 小读 files/s | Stat files/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| R5 | 20261011-223834-40563 | 190.17 | 2577.82 | 483.2 | 2576.3 | 29505.1 |
| O5 | 20261011-223927-41008 | 404.91 | 2098.99 | 501.0 | 2727.6 | 17236.7 |
| I5 | 20261011-224046-41923 | 284.82 | 2140.28 | 84.3 | 2826.5 | 26474.4 |
| I6 | 20261011-224249-43564 | 291.62 | 2108.89 | 81.4 | 2807.4 | 22230.1 |
| O6 | 20261011-224452-45124 | 415.20 | 1955.60 | 477.3 | 2544.0 | 20288.2 |
| R6 | 20261011-224618-46120 | 298.61 | 1878.60 | 548.5 | 3314.3 | 29496.9 |

| 顺序 | FUSE ms/op | Meta ms/op | Put ms/op | Get ms/op | Delete 次数 / ms | bench 时间 s |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| R5 | 0.77 | 0.49 | 51.78 | 3.99 | 3520 / 6.60 | 24.0 |
| O5 | 0.50 | 0.55 | 26.19 | 3.10 | 4512 / 1.73 | 19.6 |
| I5 | 2.28 | 0.27 | 71.40 | 3.62 | 787 / 19.29 | 58.7 |
| I6 | 2.33 | 0.29 | 72.07 | 3.76 | 976 / 16.02 | 60.4 |
| O6 | 0.51 | 0.53 | 25.85 | 2.99 | 4512 / 1.54 | 20.4 |
| R6 | 0.55 | 0.44 | 34.58 | 4.03 | 4497 / 3.54 | 19.6 |

Put 均 4512 次，Get 均 4516 次。I 两轮 Meta 16078 次，其余 16075；
FUSE 次数也有差异。bench 时间不含建群、等待健康和清理。

## 固定配置与公平性限制

- 真实入口 make performance / make performance-rados，通过忽略的
  compare-rados-compact.sh 显式固定参数，不是无覆盖的默认 make 成绩。
- 均 3 Monitor/MON + 3 OSD + Redis + 1 JuiceFS client，同一 Docker VM，
  不是三台物理机；8 PG / 3 副本，RADOS size=3/min_size=2。
- 同一 JuiceFS checkout、Go 1.25.10，不同后端 tag/链接。4 workers，每
  线程 512 MiB 大文件、1000 × 128 KiB 小文件；format 4 MiB / bench 1 MiB。
  无压缩，JFS cache-size=0，writeback/prefetch 关闭，不做宿主全局 drop_caches。
- Omni Immutable 不走 Multi-Raft；1 Reactor/OSD（0/1/2 核），SDK 4
  连接/OSD，24 GiB 稀疏设备。D/I 相同 OCF opt-in：wt、512 MiB/OSD、
  64 KiB cache line，SPDK 2560 MiB/OSD；产品默认 OCF 仍关闭。
- I 额外启用 --interrupt-mode。关闭额外 perf/pprof、SDK 指标和 native
  iostat；常驻指标及 Omni 1 秒采样保留。没有跳过 SHA、Flush 或 durable ACK。
- Ceph 16.2.15 Pacific / FileStore / AMD64 仿真，Omni 原生 ARM64，
  CPU quota/cpuset 和总缓存预算未完全归一化。结论仅适用于该开发环境，
  不能宣称优于现代原生 ARM64 BlueStore。容器数量相同不等于绝对公平。

## 冻结版本与恢复语义

- 保留的 D：`fdd1f4e1ed36455978ce08c4c0b6c0d365a6ac7984b0743fb4a906a5230d7bcf`。
- 已撤回的 I3-safe：`12328944a5165ca0fcf7ce58672b576ad9feaa4deabb1a5cec382b671feaf002`。
- Omni JFS：`55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`。
- RADOS JFS：`2c33555377f45b84c83087cfa8602ff1b73a307b91a078252fe2f46e8ddb23ea`。
- Ceph 镜像：`quay.io/ceph/demo@sha256:659d544229628da837210a566b09455d749f94b74198fd6b37a963770b5b9828`。

撤回不是只复制 D 二进制：六个 SPDK 源文件逐一 cmp 与实验前备份完全
相同，原有 uring Flush 补丁的 reverse-check 仍通过。重新编译安装
uring / OCF / malloc / accel 静态库并显式重链接后，实际 canonical
ChunkServer 的 cmp 和 SHA-256 均与 D 完全相同，依赖缓存没有留下候选。

D 的 follower 离线拒写、全 OSD SIGKILL 后数据/墓碑恢复、真实 ENOSPC
后 236 个 durable ACK 恢复和启动 ENOMEM 干净退出，是同一冻结版本的
[既有门禁](juicefs-benchmark-comparison-20261011-2110.md)，不是本轮重复
执行。本候选因性能失败撤回，未执行其 integration/robustness，不能用
正常 benchmark 通过背书故障安全。本轮没有新增产品业务或协议改动。

## 输出与资源

tests/results/<run-id>/test-suite.log 保存完整官方表，驱动记录在
read-diagnosis/comparison-{R5,O5,I5,I6,O6,R6}.log 和
native-interrupt/official-comparison.log。冻结候选保留用于复核，不用于默认启动。

临时集群顺序启动/清理，结束只保留原来的六个无关用户容器；没有拉取或
构建镜像，没有全局 prune 或删除业务卷，共享缓存保留。正式阶段最低
约 80 GiB，结束约 88 GiB 可用。下一步应研究真实事件驱动通知，而非
把短 timer 当作已经完成的 interrupt 支持。
