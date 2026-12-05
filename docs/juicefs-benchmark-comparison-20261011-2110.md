# JuiceFS Immutable / RADOS 两轮交错复测（2026-10-11 21:10）

后续相同冻结版本的独立刷新对照见 [21:44 交错对照](juicefs-benchmark-comparison-20261011-2144.md)。
本篇保留当时全部样本，不与后续较高分拼接。

## 结论

四次完整 benchmark 均通过，执行顺序为 RADOS → Omni → Omni → RADOS，
每次独立创建集群，清理该轮私有卷后才启动下一次。没有拼接旧轮最高分。

当前 Immutable + OCF + compact response-bytes 候选仍没有全面超过 RADOS。
大写在两次对照中都较慢；小读、Stat 和 Put 均值也落后。大读均值接近，
但 RADOS 两轮从 1803.68 到 1171.03 MiB/s，胜负翻转，不能判定稳定持平。
Get 混合请求平均延迟在这两轮较低，但不等同于所有文件读取吞吐都较高。

## 配置及限制

- 两边均为 3 Monitor/MON、3 OSD、Redis、1 JuiceFS client；全部位于同一个
  Docker VM，不是三台物理主机。8 PG、3 副本；RADOS size=3、min_size=2。
- 4 bench threads，每线程 512 MiB 大文件和 1000 × 128 KiB 小文件；
  JuiceFS format block 4 MiB、bench block 1 MiB、compression none。
- JuiceFS cache-size=0，writeback/prefetch 关闭；没有执行宿主全局 drop_caches。
  因此不是冷缓存 SSD 基准，Cache 写/读两行 0 次也不表示后端无缓存。
- 额外 perf/pprof、SDK metrics、native iostat 诊断关闭；Omni 的常驻指标及
  既有 1 秒集群采样仍启用。没有为了跑分跳过 SHA、Flush 或降低 ACK 条件。
- Omni 的创建池日志确认 `mode=immutable, pgcount=8, pgsize=3`，走新的
  Immutable Put 路径，不走 Multi-Raft。每 OSD 1 Reactor、4 SDK 连接/OSD，
  24 GiB 稀疏设备，SPDK 2560 MiB 内存预算，原生 OCF wt 512 MiB/OSD、
  64 KiB cache line。**OCF 是显式 opt-in，不能称为无环境覆盖的默认配置成绩。**
- 本次 RADOS OSD 日志确认 Ceph 16.2.15 Pacific、FileStore，镜像为本地已有
  AMD64 镜像；Omni 为原生 ARM64。CPU quota/cpuset、整体内存和缓存预算未完全
  对齐。FileStore 页缓存与 Omni 的 O_DIRECT/OCF 也不同，不能据此给出原生
  ARM64 BlueStore 对标结论。该旧基线需要后续升级，而不是通过选择最佳单轮掩盖限制。

## 两轮算术均值

吞吐越高越好、延迟越低越好。百分比以 RADOS 为分母；两轮不足以得到统计
显著性结论。对象延迟来自同一整轮内混合对象大小的统计，不是独立微基准。

| 项目 | Omni Immutable 候选 | Ceph RADOS | Omni 相对变化 |
| --- | ---: | ---: | --- |
| 大文件写 | 203.46 MiB/s | 269.96 MiB/s | 吞吐低 24.6% |
| 大文件读 | 1455.49 MiB/s | 1487.36 MiB/s | 均值低 2.1%，波动大，未判稳定胜负 |
| 小文件写 | 335.65 files/s | 374.35 files/s | 吞吐低 10.3% |
| 小文件读 | 1737.10 files/s | 2252.50 files/s | 吞吐低 22.9% |
| Stat | 16120.75 files/s | 25803.35 files/s | 吞吐低 37.5% |
| FUSE operation | 0.850 ms/op | 0.735 ms/op | 延迟高 15.6% |
| Update meta | 0.640 ms/op | 0.660 ms/op | 延迟低 3.0%，不足以判显著优势 |
| Put Object | 50.82 ms/op | 39.68 ms/op | 延迟高 28.1% |
| Get Object | 3.82 ms/op | 5.55 ms/op | 延迟低 31.2% |
| Delete Object | 2.77 ms/op | 4.17 ms/op | 混合清理阶段均值低 33.6%，非独立删除基准 |
| JuiceFS Cache 写/读 | 0 次 | 0 次 | 未测，不判胜负 |

各轮 Put/Get/Delete 次数均为 4512/4516/4512；Update meta 均为 16076 次。
FUSE 次数略不同，Stat/meta/FUSE 同时受 Redis、客户端和内核调度影响，
不能全部归因于后端存储。bench 负载用时均值 Omni 31.1 秒、RADOS 26.2 秒，
不含编译和建群；不是客户端 CPU 或整集群资源归一化后的效率比较。

## 全部原始轮次

| 轮次 | run | 大写 MiB/s | 大读 MiB/s | 小写 files/s | 小读 files/s | Put ms/op | Get ms/op |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| R1 | 20261011-210445-15707 | 247.53 | 1803.68 | 455.1 | 2226.9 | 41.03 | 5.08 |
| O1 | 20261011-210542-16337 | 205.36 | 1442.24 | 319.6 | 1949.4 | 50.73 | 3.50 |
| O2 | 20261011-210724-17596 | 201.56 | 1468.73 | 351.7 | 1524.8 | 50.91 | 4.14 |
| R2 | 20261011-210903-19142 | 292.39 | 1171.03 | 293.6 | 2278.1 | 38.33 | 6.02 |

每个 run 的 `tests/results/<run>/test-suite.log` 保留完整官方表格，
`juicefs-bench.success` 均存在。运行/清理日志分别为
`tests/results/read-diagnosis/comparison-{R1,O1,O2,R2}.log`，
复现入口是同目录 `compare-rados-compact.sh`，内部仍调用正式 Makefile target。

冻结二进制 SHA-256：

- Omni ChunkServer：`fdd1f4e1ed36455978ce08c4c0b6c0d365a6ac7984b0743fb4a906a5230d7bcf`。
- Omni JuiceFS：`55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`。
- RADOS JuiceFS：`2c33555377f45b84c83087cfa8602ff1b73a307b91a078252fe2f46e8ddb23ea`。

两种 JuiceFS 均为 Go 1.25.10、同一 JuiceFS checkout（HEAD 89a5502，含已有
本地适配改动），后端编译 tag/链接依赖不同。RADOS 在无网络的已有镜像中离线
构建一次，此后两轮使用同一个冻结二进制；未重新拉镜像或构建镜像层。

## 本轮阶段指标与恢复门禁

读取优化已把大响应的 DMA → string 复制替换为持有缓冲区的 native Protobuf
输出；仍完整校验 SHA，仍存在设备等待、调度和 socket 内核复制。下面为各轮
三个 OSD 的 sum/count 加权阶段均值，不能相加当作单请求关键路径。

| 阶段 | O1 | O2 |
| --- | ---: | ---: |
| 大对象 read backend_io（每轮 516 次） | 6.99 ms | 8.26 ms |
| 大对象 read checksum（每轮 516 次） | 2.42 ms | 2.56 ms |
| 大响应 ownership handoff（每轮 512 次） | 13.25 μs | 9.70 μs |
| 大对象 prepare data_write（每轮三副本共 1536 次） | 50.78 ms | 59.23 ms |
| 大对象 prepare data_flush（同上） | 33.50 ms | 47.51 ms |
| 小对象 prepare data_write（每轮 12006 次） | 0.80 ms | 0.72 ms |
| 小对象 prepare data_flush（同上） | 2.30 ms | 2.12 ms |
| 小对象 prepare record_flush（同上） | 1.23 ms | 1.24 ms |

这些是完成等待，包含队列/调度影响，不是设备服务时间本身；后续应继续定位
backend I/O、耐久化和 Reactor 调度，不能因 Immutable 测试较慢去优化不存在的
Raft 路径，也不能靠删 Flush/SHA 提分。

同一 ChunkServer 已在此次对照前完整通过 `make integration-omnistore`：
必需 follower 离线安全拒绝、全 OSD SIGKILL 后数据/范围/墓碑恢复、真实 ENOSPC
后的 236 个 durable ACK/墓碑恢复，以及 iobuf/OCF 内存不足干净退出测试。
细节见 [响应缓冲区实验及门禁](immutable-response-bytes-20261011.md)。
这不等于完整 robustness 故障矩阵或整机断电验证；正确性通过也不等于性能目标完成。

测试结束仅保留六个既有用户容器。私有集群、数据卷及两个空的本轮构建辅助
network 已清理；共享依赖/Go cache 保留，未全局 prune。宿主空间最低约 79 GiB，
清理后约 89 GiB。性能全面超过 RADOS 的目标仍未达成。
