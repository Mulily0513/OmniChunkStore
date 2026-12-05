# Immutable io_uring 完成通知实验与验证（2026-10-12）

## 结论与边界

原生 io_uring CQ eventfd + SPDK interrupt 模式，相比同配置忙轮询基线，
改善了小文件、Stat 和请求延迟。最初六轮窗口的小文件读写领先 RADOS 约 14%。
后续[标准配置四轮对照](juicefs-benchmark-comparison-20261012-1227.md)中，
大写高 32.7%、小写高 59.2%、小读接近，大读仍低 17.3%、Stat 低 3.0%。
不能把初次小读领先当成稳定保证，目标尚未完成。
每个窗口两个样本不构成统计显著性证明，尤其 RADOS 大读波动很大。

该方案不是前一轮失败的 50 us 定时轮询/软件消息候选；后者仍撤回，见
[旧实验记录](immutable-spdk-wakeup-experiment-20261011.md)。
本轮只修改 SPDK uring 模块，未修改 OCF、accel 或 malloc 模块。

## 实现与不变量

- `cmake/patches/spdk-uring-cq.patch` 复用 liburing 的
  `io_uring_register_eventfd` 和 SPDK 的 interrupt/FD 生命周期接口。
  不是只报告异步完成的 `register_eventfd_async`。
- interrupt 模式下准备好 SQE 后即提交，但不在提交函数内执行完成回调。
  eventfd 只是通知提示；完成状态及实际数量仍从 CQE 读取。
- 未提交的 SQE 保留，pending/inflight 只按内核实际接受的数量移动。
  原生 1 ms poller 保留作进度兜底，不把完成等待变成 1 ms 固定延时。
- 默认 poll 模式仍可用。部署和测试 Compose 新增显式开关
  `OMNISTORE_OSD_INTERRUPT_MODE=1`，默认值仍为 0；非法值拒绝启动。
  通过标准配置的性能/网络恢复检查后，JuiceFS `make performance` 入口
  默认设为 1，可用 `OMNISTORE_PERF_INTERRUPT_MODE=0` 关闭；其他部署不变。
  当前性能结论限定于静态 interrupt、TCP、uring、关闭 OCF 的配置，
  不外推到动态 SPDK 调度切换、RDMA 或开启 OCF 的性能。
- 完整对象 SHA256、全部必需副本 durable ACK、真实 fdatasync、
  data → PREPARED → PUBLISHED 的持久化顺序、墓碑与 ID 不复用均保留。
  Immutable 不经过 Multi-Raft。
- `ApplySPDKPatch.cmake` 按 Flush/CQ 顺序应用并兼容已知的旧 fsync 补丁。
  未识别的冲突报错并恢复原源码。SPDK 静态库加入最终链接的文件依赖，
  防止安装新 archive 后构建系统仍使用未重新链接的旧可执行文件。

干净源码、仅 Flush、完整补丁三种状态，重复应用后均与测量源码一致；
旧 fsync 升级通过；两种未知 Flush 修改均拒绝且保留原文件。
正常 CMake 增量构建后的二进制与冻结 CQ 候选逐字节相同。

## 普通计分对照

所有六轮均成功、保留 success marker、前一套私有集群删卷后再启动后一套。
R=RADOS；N=原有忙轮询；C=CQ interrupt。顺序 R7/N7/C7/C8/N8/R8。

| 轮次 | 结果目录（tests/results/） | 大写 MiB/s | 大读 MiB/s | 小写 files/s | 小读 files/s | Stat files/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| R7 | 20261011-230121-48669 | 235.82 | 2772.49 | 513.7 | 2616.0 | 28226.3 |
| N7 | 20261011-230209-49103 | 302.28 | 1902.26 | 410.2 | 2264.7 | 17432.5 |
| C7 | 20261011-230333-50102 | 337.41 | 1993.29 | 585.7 | 3204.1 | 27978.4 |
| C8 | 20261011-230454-50973 | 456.93 | 1971.29 | 634.5 | 3341.1 | 25090.0 |
| N8 | 20261011-230607-51795 | 372.05 | 2120.79 | 479.8 | 2540.5 | 13730.5 |
| R8 | 20261011-230731-53040 | 360.39 | 1979.19 | 554.8 | 3087.8 | 26224.3 |

| 两轮算术平均 | N 忙轮询 | C CQ | R RADOS | C 相对 R |
| --- | ---: | ---: | ---: | --- |
| 大文件写 MiB/s | 337.17 | 397.17 | 298.11 | 高 33.2% |
| 大文件读 MiB/s | 2011.53 | 1982.29 | 2375.84 | 低 16.6% |
| 小文件写 files/s | 445.00 | 610.10 | 534.25 | 高 14.2% |
| 小文件读 files/s | 2402.60 | 3272.60 | 2851.90 | 高 14.8% |
| Stat files/s | 15581.50 | 26534.20 | 27225.30 | 低 2.5% |
| FUSE ms/op | 0.590 | 0.455 | 0.580 | 低 21.6% |
| Metadata ms/op | 0.525 | 0.320 | 0.440 | 低 27.3% |
| Put ms/op | 31.620 | 26.625 | 35.715 | 低 25.5% |
| Get ms/op | 3.130 | 2.980 | 3.770 | 低 21.0% |
| Delete ms/op | 1.540 | 1.450 | 3.710 | 低 60.9% |

Put/Get/Delete 是官方 bench 的混合阶段统计，不是独立、隔离的 RPC 微基准。
这些轮次 Put 4512、Get 4516、Delete 4512 次；异步清理时序仍须注意。
cache-size=0，Cache 读写为 0 次，不能标成已经测试或超过 RADOS。

固定参数：8 PG、3 副本、3 MON + 3 OSD + Redis + JuiceFS client，
4 bench workers、每线程大文件 512 MiB、小文件 1000×128 KiB，
format block=4 MiB、bench I/O=1 MiB、cache=0、无压缩、无 writeback/prefetch，
SDK 每 OSD 4 连接，Omni 每 OSD 1 Reactor、24 GiB 稀疏设备、OCF=0、
SPDK mem=2560 MiB。普通计分关闭 perf/pprof/额外 SDK metrics/iostat，
保留相同的基础指标与 1 秒采样。未清 Docker VM/宿主页面缓存。

本环境是同一 Docker VM，并非三台物理服务器；Ceph 为缓存镜像里的
16.2.15 Pacific、FileStore、AMD64 仿真，Omni 为原生 ARM64。
CPU 线程模型及总缓存预算尚未完全规范化，因此不能声称超过现代原生
BlueStore 或所有 Ceph 部署。这些限制同样适用于任何看起来领先的项目。

## 真正执行的正确性 / 恢复门禁

同一 CQ 二进制、实际 `--interrupt-mode`：

- `20261012-115936-2577`：8 PG Mutable 基础 SDK + 2 PG Immutable 合约；
  必需 follower SIGKILL 时安全拒绝写；三个 OSD 全强杀重开后数据和墓碑通过。
- `20261012-120134-3237`：专用 1 GiB 设备真实 ENOSPC；16 个新 ID 安全拒绝；
  全三 OSD 强杀重启后，全部 236 个 durable ACK 与墓碑验证通过。
- `omnistorage-startup-20261012-120245-2572`：双 Reactor mkfs、iobuf ENOMEM
  干净退出、同设备重开，以及 OCF 内存压力失败/禁用缓存后格式化通过。
- `20261012-120759-4244`：8 PG Immutable 持续 90 秒流量，中途 SIGKILL OSD1，
  恢复后 3053 条历史验证通过。1278 次 Put 成功、20 次 Put 结果未知，
  639 次读成功、159 次删除成功；未知写不是伪装成明确失败，也未出现读内容不符。
  该场景只证明原固定 Primary/副本恢复，不代表支持自动换主或完整故障矩阵。
- `20261012-122952-13880`：标准 Compose/2048 MiB 配置、8 PG、SDK 4 连接/OSD，
  持续流量中隔离 OSD1 网络 10 秒，再恢复原 IP/别名；2820 条历史验证通过。
  其中 1180 次 Put 成功、19 次 Put 未知、590 次读成功、147 次删除成功；
  没有读内容不符，未知操作仍按模型验证，不算作明确失败。
- `omnistorage-startup-20261012-121624-7194` / `...-121636-7191`：测试专用
  LD_PRELOAD 分别让一次非空 `io_uring_submit` 返回 0 / -EAGAIN；mkfs 与重开
  日志均确认注入发生，双 Reactor 的启动/失败清理/重开均通过。
  未注入持久提交错误、部分内核接受或 eventfd 注册失败，不冒充已覆盖。

完整 JuiceFS 集成、完整 robustness 故障矩阵本候选尚未重跑。

## 大文件读定位与下一步

`20261012-121336-6239` 为独立 40 秒 O_DIRECT 读取窗口，perf/Go pprof 各 30 秒。
固定四个 512 MiB 文件，SDK 4 连接/OSD，当前 CQ 单 Reactor 配置。
诊断吞吐 2540.39 MiB/s，不作为普通计分成绩；负载核对返回长度与边界内容，
不是对每次读取做完整用户态逐字节校验。服务端仍做完整 SHA256。

perf lost=0；按线程首栈帧计数，Reactor0/1/2 的 libcrypto 样本比例为
84.79% / 89.48% / 89.51%；TCP TX 的内核 copy_from_user 为 67.65%。
Go pprof 共 95.60 CPU 秒，Syscall6 71.96%、memmove 14.64%，不能把全部
syscall 或复制归于 SDK，因为它包含 FUSE 和网络路径。
SDK 有 3 次 read/pool_wait 错误计数；结束时 mount 日志有同一时刻的
`context canceled`。两者时间关联支持退出取消的解释，但未按 request ID
逐一关联，不能将该诊断声明为零错误的产品可用性认证。
该窗口 4 MiB 阶段均值：backend_io 1903.55 us、checksum 1814.27 us、
rpc_queue_wait 751.82 us。包含调度/等待，不能简单相加当作端到端延迟。

原生 1/2 Reactor 配置已交错比较，不再凭猜测更换校验库或省略校验。
原有 OpenSSL 已用 ARM SHA 指令；过去忙轮询下失败的 worker 卸载方案也不能
直接接受，若重新评估必须说明 CQ 唤醒这一新条件并单独测量。

## 双 Reactor 对照：不调整默认值

相同 CQ 二进制、OCF=0、SPDK 2560 MiB、其余 bench 参数不变。T 为每 OSD
2 Reactor（核心范围 0–1、2–3、4–5），C 为每 OSD 1 Reactor（0/1/2）。
真实 PGMap 确认 T 的 PG 分配到 shard 0/1，不是只改环境变量但未生效。
四轮均成功并清理。它改变 CPU 线程预算，不冒充相同 CPU 成本下的优化。

| 轮次 / run-id | 大写 MiB/s | 大读 MiB/s | 小写 files/s | 小读 files/s | Stat files/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| C9 / 20261012-121748-7495 | 396.23 | 2040.73 | 460.3 | 2633.2 | 28240.7 |
| T9 / 20261012-121904-8353 | 425.44 | 1902.79 | 606.3 | 2904.8 | 27630.2 |
| T10 / 20261012-122023-9224 | 454.56 | 1889.43 | 566.5 | 2926.4 | 26813.5 |
| C10 / 20261012-122142-10074 | 421.44 | 1829.08 | 471.0 | 2972.0 | 28747.2 |

T 两轮平均大读 1896.11，C 为 1934.91，低约 2%；Stat 也低约 4.5%。
小写虽提高约 26%，但没有实现本次针对大读的目标，保留 1 Reactor 默认。
C9/C10 小写也明显低于 C7/C8，进一步说明不能把前一窗口的领先百分比当成
跨时间、跨负载状态稳定成立的保证。本组没有 RADOS，不能拿任一 T/C 最佳
分数与先前 RADOS 最低分拼接排名。

初次读诊断 `20261012-121049-5104` 因新增部署参数的 Compose 转义错误，
在读负载开始前失败；修复后显式清理该空项目并重新执行，不计入有效结果。
本轮仅使用既有镜像/依赖，未拉镜像、未全局 prune、未删除共享缓存或用户容器。

最终 `20261012-123408-15165` 显式 unset 两个 interrupt 环境变量后调用
`make performance`，确认新入口默认值生效：三 OSD 的 mkfs/启动日志都实际
报告 interrupt mode。完整 bench 与清理成功，大写 375.44、大读 1818.07 MiB/s，
小写 651.7、小读 3177.0、Stat 22696.0 files/s。只是入口验证，不插入配对
RADOS 均值。仍显式固定上述工作量并跳过镜像/二进制重建，非完全默认负载。
结束没有本轮临时容器或数据卷，原六个用户容器均保留，宿主约 89 GiB 可用。

冻结 ChunkServer CQ SHA256：
`6a82fed10efca2e91c4aba474f4eae2f36c1d0314f818972655ead212220fedb`。
忙轮询 N：`fdd1f4e1ed36455978ce08c4c0b6c0d365a6ac7984b0743fb4a906a5230d7bcf`。
固定 Omni JuiceFS：`55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`。
固定 RADOS JuiceFS：`2c33555377f45b84c83087cfa8602ff1b73a307b91a078252fe2f46e8ddb23ea`。
