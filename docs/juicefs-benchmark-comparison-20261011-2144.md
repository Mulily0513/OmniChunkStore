# JuiceFS Immutable / RADOS 刷新对照（2026-10-11 21:44）

后续同窗口结果见 [22:48 六轮对照](juicefs-benchmark-comparison-20261011-2248.md)。
本页保留历史窗口，不能跨窗口拼接高分。

## 结论

实际顺序执行 RADOS → Omni → Omni → RADOS，每轮独立创建临时集群，
上一轮清理完成才启动下一轮。四次官方 `juicefs bench` 均通过；没有拼接
历史高分，没有把诊断候选混进产品版本。

本轮 Omni 大写吞吐均值高 10.0%，混合 Put/Get 平均延迟较低；大读、小写、
小读、Stat、FUSE 和元数据更新仍落后，**全面超过 RADOS 的目标未达成**。
两个样本/后端不能证明统计显著性；这些是同一 Docker VM 内的开发参考数据。

## 配置与公平性边界

- 正式入口仍为 `make performance` / `make performance-rados`，显式覆盖
  工作量和缓存参数；不是无环境变量覆盖的默认成绩。
- 两边均为 3 Monitor/MON + 3 OSD + Redis + 1 JuiceFS client；8 PG、3 副本，
  RADOS size=3/min_size=2。不是三台独立物理服务器。
- 4 bench threads，每线程 512 MiB 大文件、1000 × 128 KiB 小文件，
  format block 4 MiB / bench block 1 MiB，无压缩，JFS cache-size=0，
  writeback/prefetch 关闭。没有执行宿主全局 drop_caches，不是冷缓存基准。
- Omni 为 Immutable Put 路径，不走 Multi-Raft；每 OSD 1 Reactor、SDK 4 连接/OSD，
  24 GiB 稀疏设备。**OCF 显式 opt-in：wt、512 MiB/OSD、64 KiB cache line，
  SPDK 内存预算 2560 MiB/OSD。产品默认 OCF 仍为关闭。**
- RADOS 为已有 Ceph 16.2.15 Pacific / FileStore / AMD64 镜像；Omni 为原生
  ARM64。CPU quota/cpuset、总内存/缓存预算没有完全对齐，FileStore 页缓存
  和 Omni O_DIRECT/OCF 不同。不能据此宣布优于现代原生 ARM64 BlueStore。
- perf/pprof、SDK metrics、native iostat 额外诊断关闭；Omni 常驻指标及已有
  1 秒集群指标采样保留。没有为跑分跳过 SHA、Flush 或降低 durable ACK。

## 两轮算术均值

吞吐越高越好，延迟越低越好。差异以 RADOS 为分母，保留全部样本。

| 项目 | Omni Immutable | Ceph RADOS | 本轮差异 |
| --- | ---: | ---: | --- |
| 大文件写 | 349.90 MiB/s | 317.99 MiB/s | Omni 吞吐高 10.0% |
| 大文件读 | 1760.70 MiB/s | 2287.69 MiB/s | Omni 吞吐低 23.0% |
| 小文件写 | 420.05 files/s | 526.90 files/s | Omni 吞吐低 20.3% |
| 小文件读 | 2117.15 files/s | 2927.75 files/s | Omni 吞吐低 27.7% |
| Stat | 17052.80 files/s | 28652.35 files/s | Omni 吞吐低 40.5% |
| FUSE operation | 0.595 ms/op | 0.510 ms/op | Omni 延迟高 16.7% |
| Update meta | 0.585 ms/op | 0.460 ms/op | Omni 延迟高 27.2% |
| Put Object | 30.57 ms/op | 32.49 ms/op | Omni 混合均值低 5.9% |
| Get Object | 2.805 ms/op | 4.230 ms/op | Omni 混合均值低 33.7% |
| Delete Object | 1.665 ms/op | 5.570 ms/op | 仅清理阶段参考，工作量不完全相同 |
| JuiceFS Cache 写/读 | 0 次 | 0 次 | 未测试，不判胜负 |

Put/Get 均为每轮 4512/4516 次。Omni Delete 两轮为 4512/4512，RADOS
为 4480/4512，涉及异步清理，不能把该延迟比值当成严格等负载独立删除 benchmark。
Update meta 分别为 Omni 16075/16076、RADOS 16075/16075；FUSE 次数也不同。
对象延迟混合了大小对象及多个阶段，Get 更低不代表每项文件读取吞吐更高。
Stat/FUSE/meta 同时涉及 JuiceFS、Redis、内核及宿主调度，不能全部归因于 OSD。

bench 报告负载时间 Omni 23.1/23.9 秒，RADOS 18.7/20.0 秒；均值
23.50/19.35 秒，不含编译、建群和清理，也不是整个集群的资源归一化效率。

## 全部原始样本

| 顺序 | run-id | 大写 MiB/s | 大读 MiB/s | 小写 files/s | 小读 files/s | Stat files/s | Put ms/op | Get ms/op |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| R3 | 20261011-213803-26270 | 307.05 | 2305.23 | 570.5 | 2971.3 | 29619.1 | 33.06 | 4.24 |
| O3 | 20261011-213851-26696 | 368.81 | 1713.88 | 423.6 | 2003.3 | 16183.3 | 29.15 | 2.88 |
| O4 | 20261011-214015-27682 | 330.99 | 1807.52 | 416.5 | 2231.0 | 17922.3 | 31.99 | 2.73 |
| R4 | 20261011-214144-28696 | 328.92 | 2270.15 | 483.3 | 2884.2 | 27685.6 | 31.91 | 4.22 |

每轮 `tests/results/<run-id>/test-suite.log` 保存官方完整表格，
`juicefs-bench.success` 均存在。运行/清理记录是
`tests/results/read-diagnosis/comparison-{R3,O3,O4,R4}.log`。
复现入口：`bash tests/results/read-diagnosis/compare-rados-compact.sh R3 O3 O4 R4`，
它只冻结二进制和设置同一参数组，内部调用上述正式 Makefile targets。

## 版本与恢复语义

冻结 SHA-256 和上一组完全相同，没有把跨时间涨分说成代码优化：

- ChunkServer：`fdd1f4e1ed36455978ce08c4c0b6c0d365a6ac7984b0743fb4a906a5230d7bcf`。
- Omni JuiceFS：`55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`。
- RADOS JuiceFS：`2c33555377f45b84c83087cfa8602ff1b73a307b91a078252fe2f46e8ddb23ea`。
- Ceph 镜像 digest：`quay.io/ceph/demo@sha256:659d544229628da837210a566b09455d749f94b74198fd6b37a963770b5b9828`。

两个 JuiceFS 二进制均为同一 checkout、Go 1.25.10，不同后端 tag/链接依赖。
Omni 这次恢复到上述 D 后，再次检查哈希及 `cmp`；实际 submit 解除绑核候选
整体没有收益，已撤回，详见 [提交亲和性实验](immutable-submit-affinity-20261011.md)。

本次没有改业务/恢复逻辑。上述 D 已在前一组对照前通过真实
`make integration-omnistore` 的 follower 离线拒绝、全 OSD SIGKILL 后数据/墓碑
恢复、实际 ENOSPC 后 236 个 durable ACK 恢复及启动内存不足干净退出测试。
这是同一冻结程序的既有门禁，不是声称本次又跑了一遍，亦不覆盖全部 robustness
矩阵或整机断电，详见 [上一组版本门禁](juicefs-benchmark-comparison-20261011-2110.md)。

## 阶段观测与后续方向

下面分别是 O3/O4 的三个 OSD sum/count 加权阶段均值。完成等待包含
排队和调度；不能把重叠阶段相加成端到端路径。

| 阶段 | O3 | O4 |
| --- | ---: | ---: |
| 4 MiB prepare data_write | 37.95 ms | 36.27 ms |
| 4 MiB prepare data_flush | 22.07 ms | 28.78 ms |
| 4 MiB read backend_io | 4.50 ms | 4.74 ms |
| 4 MiB read checksum | 2.29 ms | 2.25 ms |
| 128 KiB prepare data_write | 0.466 ms | 0.496 ms |
| 128 KiB prepare data_flush | 1.498 ms | 1.534 ms |
| 128 KiB prepare record_flush | 0.889 ms | 0.906 ms |

后续优先使用定位框架区分小写的耐久化等待，以及小读/Stat 的客户端、Redis
和调度成本，不把全部落后都称作 Raft 或 OSD 问题。不删安全屏障换分，不重复
把已撤回的绑核候选当成有效优化。

22:12 补充：已完成独立小读/冷属性 Stat profile，以及同进程的 OSD 暂停/
恢复和 client/Redis CPU 隔离对照。Stat 没有 SDK 数据请求，但 OSD CPU
活动会影响其吞吐；简单排除 Reactor 核未显示稳定收益，没有作为产品优化
采纳。详见 [小读与 Stat 隔离证据](immutable-small-read-stat-diagnosis-20261011.md)。
这些是诊断负载，不能替换或混入本页官方 bench 成绩。

最后确认只保留原来的六个用户容器，八个本轮性能实验（四次 S/D、四次 R/O）
对应的私有容器、卷和网络均已清理；空的构建辅助 network 也已移除。
没有拉取或构建镜像，未做全局 prune，共享缓存保留。宿主空间最低约 80 GiB，
结束约 89 GiB。此前更早对照保留原始记录，不被本篇覆盖或拼接。
