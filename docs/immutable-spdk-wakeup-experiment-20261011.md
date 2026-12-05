# Immutable SPDK 唤醒实验（2026-10-11）

## 范围与状态

这是从 [小读 / Stat 隔离诊断](immutable-small-read-stat-diagnosis-20261011.md)
继续的候选实验。**最终未采用，全部 SPDK 修改已撤回。** 正式两轮
候选的小写吞吐比原版低 83.1%。它不是产品默认配置或故障恢复认证。
出发点是同一 Docker VM 内三个空转 Reactor 对无数据 RPC 的 Redis/Stat
路径也有明显影响。优化不能暂停 OSD、删掉校验或减少持久化屏障。

复用 SPDK 原生 interrupt-mode、定时 poller、线程消息环和唤醒机制，没有
新增自己的线程调度器、睡眠循环、网络协议或完成队列。

## 候选演进

所用 SPDK 24.05 的 uring、OCF 队列、软件 accel、malloc bdev 完成 poller
原为 period=0。在 interrupt-mode 下，通用 active poller 的永久可读
eventfd 仍会忙轮询。只添加 `--interrupt-mode` 不足以让 Reactor 睡眠。
参考 [SPDK 官方 interrupt-mode 说明](https://spdk.io/doc/interrupt_mode.html)。

1. I1：仅在 interrupt-mode 下，将 uring / OCF / accel 改为原生 50 µs
   timer poller、cleaner 改为 1 ms。遗漏 malloc completion poller，实际
   thread_get_pollers 仍有 active poller，OSD 仍约 100% CPU。没有收益。
2. I2：补上 malloc 的 50 µs timer。实际 active poller 列表为空，空闲
   OSD 降到约 3–5% CPU。冷 Stat 改善，但读请求的头等待增加，小读几乎不变。
3. I3：软件 accel / malloc 完成改为 SPDK 原生异步线程消息，保留原完成
   队列和 timer 作为消息分配失败的后备。没有内联调用完成函数，避免递归
   提交；任务仍在原 SPDK 线程上完成。OCF / uring 仍为 timer，不声称
   已实现所有模块的完全事件驱动。
4. I3-safe：核对本版本 thread.c 后发现，send_msg 的 -EIO 可能发生在
   已入队但通知失败之后。不能对任意错误回退完成，否则可能双完成。
   只有保证未入队的 -ENOMEM 才回退；其他错误记录后 fail-stop，不能继续
   返回不确定成功。正式多轮对照使用这一修正后的冻结版本。

默认 poll-mode 的队列、period=0 和完成路径保持原状。试验修改只在忽略
的 build/deps_build/SPDK 源码中，没有形成产品补丁；结束时已逐一恢复
备份，重新安装四个 SPDK 静态库并显式重链接，实际 ChunkServer 与 D
的 cmp 和 SHA-256 完全相同。构建缓存修改不能当作可重现交付。

## 隔离诊断结果

与前文相同的原生 FUSE、4 workers、每 worker 1000 × 128 KiB、每阶段
40 秒、小读 O_DIRECT + 完整内容逐字节检查、三个属性缓存为 0。
本组关闭 OSD native perf，开启 SDK 指标和 30 秒 Go CPU profile。
这些不是官方 JuiceFS bench 分数。早期 D 诊断启用了 native perf，因此
与 D 的百分比还混有采样开销差异；后续正式对照用于消除这一问题。

| 程序 | run-id | 小读 files/s | 冷属性 Stat files/s |
| --- | --- | ---: | ---: |
| D 原版（既有） | 20261011-215216-30601 | 1899.08 | 4562.70 |
| RADOS（既有） | 20261011-215548-31616 | 2329.37 | 6403.11 |
| I1 | 20261011-221949-36616 | 1885.80 | 4947.13 |
| I2 | 20261011-222338-37745 | 1911.89 | 6817.21 |
| I3 | 20261011-223438-39316 | 3216.29 | 6830.91 |

各候选完整读内容检查通过，runner 均 all suites passed 并清理其临时集群。
I3 不是故障错误注入结果，也不是正式采用 I3 的依据。

SDK 小读 sum/count 平均，阶段重叠，不能相加：

| 程序 | data_rpc ms | response_header_read ms |
| --- | ---: | ---: |
| D | 0.45452 | 0.33865 |
| I2 | 0.99818 | 0.95349 |
| I3 | 0.25936 | 0.22036 |

这解释了为什么仅“省 CPU”还不够：I2 的定时完成等待抵消了收益，I3
用已有异步消息唤醒移除了软件缓存完成的这部分等待。

## 冻结与复现

- D：`fdd1f4e1ed36455978ce08c4c0b6c0d365a6ac7984b0743fb4a906a5230d7bcf`。
- I2：`ceff5ded17c7443f2e648fcea9dc1f8c0bf8ddf24cf13c9c8b86cb34a97aa062`。
- I3：`4ae2e606c977d905cc4d61d2125c5f8696d62e94777b37749d4a34d76b28537e`。
- I3-safe：`12328944a5165ca0fcf7ce58672b576ad9feaa4deabb1a5cec382b671feaf002`。

辅助文件和原始输出在 `tests/results/native-interrupt/` 与对应 run-id。
small-run.sh 的 DIAGNOSTIC_CLUSTER_COMPOSE 使用 native-interrupt/cluster.yml。
小读内容检查保留；它不能代替跨对象身份隔离、完整鲁棒性矩阵或断电测试。

正式对照入口为忽略的 compare-rados-compact.sh，内部调用未替换的
`make performance` / `make performance-rados`。顺序为 R5 O5 I5 I6 O6 R6，
每个程序两次，统一 8 PG / 3 副本、4 threads、512 MiB 大文件、1000 ×
128 KiB 小文件、JFS cache-size=0；关闭额外 perf/pprof/SDK 诊断。
Omni 两版本使用相同 OCF wt / 512 MiB / OSD、64 KiB cache line 和内存
预算，只有冻结 ChunkServer 及 interrupt-mode 不同。

RADOS 仍为现有 Ceph 16.2.15 FileStore AMD64 仿真镜像，Omni 为 ARM64；
CPU / 总缓存预算没有完全归一化。结论只适用于该开发环境，不能宣称超过
现代原生 ARM64 BlueStore。每轮全新集群、顺序清理，不同时占用两套资源。

## 正式复核与撤回

见 [六轮正式对照](juicefs-benchmark-comparison-20261011-2248.md)，六轮
官方 bench 正常完成。I3-safe 小写分别 84.3 / 81.4 files/s，D 为
501.0 / 477.3。I3-safe 大写低 29.7%，混合 Put 延迟高 175.7%；小读
高 6.9%、Stat 高 29.8% 不足以抵消退化，不能采用。

第一轮相同 12006 次 128 KiB prepare，最后一次常驻采样的三个 OSD
sum/count 均值如下。阶段可能重叠，不能相加。

| 阶段 | D O5 ms | I3-safe I5 ms |
| --- | ---: | ---: |
| data_write | 0.429 | 3.964 |
| data_flush | 1.353 | 4.457 |
| record_sync | 0.207 | 7.420 |
| record_flush | 0.782 | 4.570 |

证据支持本版定时排空伤害写路径，尚未单独区分 uring 提交、CQ 完成和
OCF 排队的贡献，不能把 7.42 ms 直接命名为磁盘 fsync 或单个 timer 延迟。

另审查了给 OCF kick 增加异步消息的草稿：queue 的 get/put 引用不能
自动固定 qctx，现有 channel destroy 会复制/替换 qctx。跨线程读取
owner 与 teardown 的生命周期仍须证明。草稿未构建、未运行，连同头文件
修改已撤回，不能声称测试通过或带来收益。

## 必须保持的门禁

全对象 SHA 校验、全部必需副本 durable ACK、真实 Flush/fdatasync、
data → PREPARED → PUBLISHED 顺序、墓碑及 ID 不复用不允许降低。
若后续候选表现成立，必须再以其冻结程序和实际运行模式跑故障恢复、
容量耗尽和启动失败测试，不能沿用 D 的恢复记录。本候选因性能门禁失败
已撤回，没有继续跑其 integration/robustness，不声称故障安全已验证。

SPDK 该版本在 interrupt-mode 下原有 poller run_count/busy_count 不更新，
不能把这些 0 解读为“没有工作”；空闲 CPU 使用实际 docker stats 证据。
这也是采用前需明确的观测限制，不应伪造原有指标。

后续应参考所用 SPDK bdev_aio 的原生 interrupt/eventfd 生命周期，评估
liburing 已有的 CQ eventfd 通知和立即提交，而非继续缩短 timer 或自己
实现调度器。仍须保持 fdatasync，且 OCF 队列生命周期是独立问题。
当前没有切换 AIO，也没有声称完成上述 eventfd 路径。
