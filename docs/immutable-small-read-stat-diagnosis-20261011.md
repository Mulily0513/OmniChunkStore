# Immutable 小读与 Stat 隔离诊断（2026-10-11 22:12）

后续记录：[SPDK 唤醒候选及撤回](immutable-spdk-wakeup-experiment-20261011.md)、
[22:48 六轮官方对照](juicefs-benchmark-comparison-20261011-2248.md)。本页
保留早期隔离诊断，不能用其高分替代正式 benchmark。

## 结论与限制

本轮没有采纳新的产品性能改动。确定了一个容易误判的边界：文件 Stat
落后不等于 OSD 对象 Stat 慢。该负载的 SDK 数据请求和三个 OSD 的 read
backend_io 计数增量都为零，但暂停本轮私有集群的 OSD 能提高文件 Stat
吞吐，恢复后又回落。说明同 VM 内数据节点的 CPU 占用会间接影响元数据
路径；尚不能据此区分宿主频率、VM 调度、内核和缓存争用的具体贡献。

随后给 JuiceFS/Redis 排除 Reactor 的三个核，并没有获得稳定改善，没有
把这项绑核配置加进产品或正式性能入口，也没有把暂停 OSD 的成绩当作
可用存储系统的性能。

最新正式官方 bench 对照仍见
[21:44 四轮对照](juicefs-benchmark-comparison-20261011-2144.md)。该组只在
大写和混合对象 Put/Get 均值领先；全面超过 RADOS 的目标仍未达到。

## 工作量与观测方式

复用 tests/lib/orchestrate.sh、已有 deploy/test Compose 和缓存镜像，
依次创建/清理私有集群，没有并行启动两套集群，没有拉取/构建镜像。
诊断辅助文件位于被 Git 忽略的 tests/results/read-diagnosis/：
small-window.go、small-client.sh、small-execute.sh、small-run.sh。

原生 FUSE 挂载，四个工作线程，各 1000 个 128 KiB 文件。准备阶段检查
完整写入、Sync 和 Close；small 阶段每次 O_DIRECT 读取整个文件并与预期
字节逐一比较，O_DIRECT 失败不回退。此内容检查不是不同文件身份隔离或
故障恢复测试。stat 阶段对相同文件做 os.Stat 并验证长度。

仅本诊断将 attr-cache、entry-cache、dir-entry-cache 都设为 0，cache-size=0，
是明确放大的冷属性/元数据路径，不是官方 bench 分数，不改变默认挂载。
每个阶段独立有 ready/start/done 标记、计数和真实单调时钟时长。

Omni 仍为 8 PG、3 副本、1 Reactor/OSD（0/1/2 核）、SDK 4 连接/OSD，
24 GiB 稀疏设备，OCF 显式 wt/512 MiB/OSD/64 KiB cache line，SPDK
2560 MiB/OSD。RADOS 为相同拓扑的现有 Ceph 16.2.15 FileStore AMD64
镜像；Omni/JuiceFS 为 ARM64，缓存、CPU预算仍非完全归一化。

采用冻结程序，ChunkServer SHA-256 为
`fdd1f4e1ed36455978ce08c4c0b6c0d365a6ac7984b0743fb4a906a5230d7bcf`，
Omni JuiceFS 为 `55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`，
RADOS JuiceFS 为 `2c33555377f45b84c83087cfa8602ff1b73a307b91a078252fe2f46e8ddb23ea`。
二进制与前一组正式对照相同。SDK 额外指标仅诊断启用。

## 第一组：匹配负载，独立采样窗口

每阶段 40 秒，Go CPU profile 30 秒。Omni 同时使用现有 Linux perf 脚本
对三个实际 OSD PID 采样；RADOS 没有原生 OSD perf，因此这组不是等开销
排名。后续暂停/绑核组关闭原生 perf，保持组内一致。

| 后端 | run-id | small 完整读 files/s | 冷属性 Stat files/s |
| --- | --- | ---: | ---: |
| Omni | 20261011-215216-30601 | 1899.08 | 4562.70 |
| RADOS | 20261011-215548-31616 | 2329.37 | 6403.11 |

两个 runner 都报告 all suites passed 并完成限定项目清理。此前一次
`20261011-215055-30007` 因新诊断 execute.sh 未设 executable 而退出 126，
发生于工作量开始之前；修正权限后才进行上表测试，不计为存储失败或成绩。

Omni small 阶段 SDK read 75966 次，阶段 sum/count：

| 阶段 | 平均 ms |
| --- | ---: |
| data_rpc | 0.45452 |
| placement | 0.01479 |
| pool_wait | 0.000338 |
| request_marshal | 0.001060 |
| request_write | 0.02609 |
| response_header_read | 0.33865 |
| response_body_read | 0.05447 |
| response_read | 0.39757 |
| response_unmarshal | 0.01810 |

response_read 包含头/体，data_rpc 又包含这些传输阶段，不能相加。
4/1899.08 约为 2.106 ms/工作线程迭代，含 FUSE open/read/close、元数据、
校验和调度；它不是 OSD 服务时间。请求长度允许 4 MiB，不把 SDK 请求
size_class 错当实际 128 KiB 响应大小。

Go small profile：Omni samples 46.56 CPU-seconds，Syscall6 flat 46.71%，
memmove 2.77%，Redis Process cumulative 25.71%。RADOS samples 43.51
CPU-seconds，Syscall6 flat 38.86%，另有 libc/librados/cgocall。不能把所有
syscall/memmove 都归到 SDK，更不能只凭不同二进制 flat 百分比排名。

Omni Stat profile samples 43.25 CPU-seconds，Redis Process cumulative
43.12%；RADOS 45.99 CPU-seconds，Redis Process cumulative 43.47%。
Stat 前后 SDK Put/Read 增量 0；三个 OSD 的 read:backend_io 增量全部 0。
相关原始证据为 sdk-stat-{before,after}.prom、metrics-series/stat-*、
small/stat-cpu.pb.gz 和对应 cpu-top.txt。

原生 OSD perf 主要是 thread_poll、ticks、ring_dequeue、uring poll 等；
空闲阶段三个 OSD docker stats 均约 100% CPU。这包括忙轮询，不是说
每个 OSD 都有满核有效 I/O 工作量。

## 第二组：同一进程暂停/恢复对照

`20261011-220118-32637`：每阶段 25 秒、Go profile 15 秒，无原生 perf。
准备完整文件后，只执行 stat-active1 → stat-paused → stat-active2。
仅对本次 project 的三个 OSD 使用 Docker pause/unpause；在开始下一阶段
前恢复，EXIT trap 也尝试恢复，最终由原测试集群清理流程删容器/卷。

| 阶段 | Stat files/s |
| --- | ---: |
| OSD 正常运行 active1 | 4618.76 |
| 三个 OSD 暂停 | 6597.51 |
| 三个 OSD 恢复 active2 | 4649.37 |

active 两次均值 4634.06，暂停期间高 42.4%，恢复后基本回落。SDK 数据
计数增量仍为 0。OSD 暂停期间存储不可用，**这不是优化候选**，也不能
拿来宣布超过 RADOS。它只说明该 VM 中的 OSD CPU 活动会影响无数据访问
的文件元数据操作，不能再把官方 Stat 差距完全归因于 Chunk 数据 RPC。
Monitor 在暂停时可能改变健康状态；这也不是 PG 自动恢复正确性的门禁。

复现诊断入口：

```sh
DIAGNOSTIC_PHASES=stat-active1,stat-paused,stat-active2 \
DIAGNOSTIC_PAUSE_PHASE=stat-paused DIAGNOSTIC_NATIVE_PERF=0 \
DIAGNOSTIC_DURATION=25s DIAGNOSTIC_PROFILE_SECONDS=15 \
bash tests/results/read-diagnosis/small-run.sh
```

## 第三组：只隔离 JuiceFS/Redis CPU 的候选

`20261011-220514-33809`：同样每阶段 25 秒、Go profile 15 秒，无原生
perf。stat-isolated 开始前，把本次 client 和 Redis 的 cpuset 从不限制
改为 3-10，排除三个 Reactor 核，阶段结束恢复原值；Inspect 确认实际
生效。没有暂停 OSD，数据存储一直运行。

| 阶段 | Stat files/s |
| --- | ---: |
| 不限制 active1 | 4204.45 |
| client/Redis cpuset=3-10 | 4238.84 |
| 恢复原 cpuset active2 | 4521.53 |

隔离阶段比前后两次均值低约 2.8%，没有稳定收益。不可据此认为简单绑核
已解决问题，没有新增正式 Compose 参数或改默认 CPU 配置。该实验不排除
更完整资源隔离的价值，但不足以支持部署层性能改善结论。

## 下一步及安全边界

1. CPU 占用影响已经有组内对照证据，具体如何降低空转仍需有界实验，不能
   为跑分暂停 OSD、删校验，或用降低持久化标准减少 Flush。
2. 单独加 SPDK interrupt-mode 不是已验证方案：本项目所用 uring 模块的
   group poller 为 period=0，尚无 CQ eventfd 注册。官方也说明 active
   poller 的永久可读 eventfd 会退化成继续轮询，需要各模块真正支持中断，
   不能只看开关名字就认定会省 CPU。参考
   [SPDK Interrupt Mode](https://spdk.io/doc/interrupt_mode.html)。
3. 继续以小读、持久化小写及大读的实测阶段为依据。原正式 O4 的 4 MiB
   buffer_allocate 只有约 0.0028 ms，backend_io 4.735 ms、checksum
   2.251 ms、rpc_queue_wait 1.228 ms；没有证据支持把本轮优化时间花在
   改 allocator 或删掉内存清零上。阶段可能重叠，不相加为请求延迟。
4. 本轮没有业务/协议/落盘源码改动，不声称重新跑了 integration 或
   robustness。PREPARED→PUBLISHED、全必需副本 durable ACK、真实
   Flush/fdatasync、完整读 SHA 和墓碑/ID 不复用的现有语义未改变。

四个有效诊断集群全部清理后，只保留原来的六个用户容器。无全局 prune、
无共享缓存删除。宿主最低约 85 GiB 可用，结束约 88 GiB；profile 和原始
日志保留在忽略的 results 中，用于复核，不需要为本轮删除业务数据。
