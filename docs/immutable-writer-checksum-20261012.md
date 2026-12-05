# Immutable 大读校验执行位置试验（2026-10-12）

## 结论

把大读取 SHA256 移到现有 TCP 响应线程，没有确认端到端收益，已撤回。
产品仍使用 native uring CQ 版本；完整 SHA256、真实 fdatasync、全部必需
副本 durable ACK、PREPARED/PUBLISHED 顺序、墓碑和 ID 永不复用均保持不变。
Immutable 不经过 Multi-Raft。本窗口仍没有全面超过 RADOS。

候选源码（含专用测试）归档在忽略的
`tests/results/writer-checksum/rejected-source.tar`，候选二进制 SHA256：
`34172eb8a0a00ba9c8b8fa050a2676836ca1b636be72ee4ee34d4891e6122315`。
撤回并重新构建后的 ChunkServer SHA256 与试验前逐字节一致：
`6a82fed10efca2e91c4aba474f4eae2f36c1d0314f818972655ead212220fedb`。

## 设计与边界

- 复用已有 TCP writer/response queue，没有新增线程池、调度器、SPDK 消息或计时器。
- 返回范围至少 1 MiB 时，frame 持有完整 DMA 缓冲区和预期 SHA256 的快照。
  writer 对整个对象校验，通过后才原生 Protobuf 编码和发送，绝不先发头或数据。
- 不匹配时编码普通 `read_reply.state=-EILSEQ`，去掉 bytes attachment 并更新
  header 长度，不将损坏内容发送出去，也不将校验错误伪装为超时。
- callback 不访问 PG、BlobStore、request 或已完成 Closure；小请求和不支持
  attachment 的传输仍同步校验。读缓冲区在发送或队列丢弃后才释放。
- 单独增加 response_prepare 诊断阶段，包含 deferred checksum 和 native
  encoding；response_send 仅计算后续网络发送，不能用 handler 完成时间
  代表整个客户端延迟。该新增接口和指标说明随候选一并撤回。

## 独立诊断：不是官方排名

`20261012-132758-17889`：标准 JSON，2048 MiB/OSD、1 Reactor、interrupt=1，
8 PG/3 副本，4 SDK connections/OSD，4 workers；4 个 512 MiB 文件循环
O_DIRECT 读 40 秒，同时采 30 秒原生 perf 和 JuiceFS pprof。运行通过并清理。
客户端检查长度和块边界，不是每个字节的独立客户端校验；服务端完整 SHA256 保留。

- 吞吐 2491.77 MiB/s。此前 2540.39 的诊断使用 2560 MiB 私有配置，
  不是同配置配对，不能据两者差值断言收益或回退。
- perf lost samples=0。Reactor 0/1/2 首帧 libcrypto 占比分别
  8.21%/12.76%/16.73%；writer 首帧 libcrypto 62.64%，内核复制 25.17%。
  热点位置移动得到验证，但移动热点不等于吞吐提升。
- 指标前后差分：4 MiB backend_io 均值 1576.76 us、checksum
  2055.80 us；大读 rpc_queue_wait 228.94 us；response_prepare 2068.34 us。
  checksum 嵌套于 prepare，不能相加。
- SDK 大读 24941 次：header read 4.6741 ms、body read 2.5221 ms、
  unmarshal 0.4022 ms、pool wait 0.4807 ms。header 包括服务端等待，不是 RTT。
- SDK 有 3 次 transport_pool_wait error；没有逐请求关联到退出取消，因此
  不将本诊断称作零错误可用性认证。
- frame/server 单元及 ASAN+UBSAN 通过，覆盖正常 wire、校验失败后长度/
  状态重编码、发送前执行、只执行一次、范围外损坏、缓冲区所有权、慢客户端、
  断连、队列丢弃和 late completion。它们不替代候选真实故障恢复认证。

## 六轮正式 bench：全部保留

顺序 RADOS → 原版 → 候选 → 候选 → 原版 → RADOS；每次新临时集群，
前一套清理后才开始下一套。全部成功标记及入口日志均保留。

| 顺序 / run-id | 大写 MiB/s | 大读 MiB/s | 小写 files/s | 小读 files/s | Stat files/s | Put ms/op | Get ms/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| R11 / 20261012-133050-18870 | 241.27 | 2470.54 | 512.7 | 2093.0 | 28980.4 | 41.26 | 4.12 |
| M3 / 20261012-133141-19358 | 199.64 | 1953.92 | 497.5 | 3060.0 | 26329.8 | 49.91 | 4.29 |
| W1 / 20261012-133304-20339 | 200.12 | 1546.92 | 396.8 | 2564.0 | 23027.9 | 50.72 | 3.12 |
| W2 / 20261012-133432-21677 | 367.81 | 1903.28 | 424.4 | 2377.1 | 18754.5 | 29.82 | 4.49 |
| M4 / 20261012-133553-22654 | 299.59 | 1625.30 | 496.2 | 1589.7 | 22842.0 | 34.29 | 4.05 |
| R12 / 20261012-133714-23675 | 332.36 | 1891.17 | 485.8 | 2814.4 | 26323.8 | 31.23 | 4.33 |

| 本窗口两次均值 | 原版 Omni | 候选 Omni | RADOS |
| --- | ---: | ---: | ---: |
| 大写 MiB/s | 249.615 | 283.965 | 286.815 |
| 大读 MiB/s | 1789.610 | 1725.100 | 2180.855 |
| 小写 files/s | 496.85 | 410.60 | 499.25 |
| 小读 files/s | 2324.85 | 2470.55 | 2453.70 |
| Stat files/s | 24585.90 | 20891.20 | 27652.10 |
| FUSE ms/op | 0.665 | 0.690 | 0.610 |
| Metadata ms/op | 0.390 | 0.420 | 0.455 |
| Put ms/op | 42.100 | 40.270 | 36.245 |
| Get ms/op | 4.170 | 3.805 | 4.225 |

候选大读均值比原版低 3.6%，小写低 17.4%，Stat 低 15.0%；其他项混合，
不能证明整体改进，故不接受。小操作并不走本次卸载分支，不能仅根据这些
波动断言所有回退都由改动直接导致。单次大读约一秒、样本各两个，不作
统计显著性结论，也不挑选不同时间窗口的最佳项目拼接。

本窗口原版大读比 RADOS 低约 17.9%；此前窗口的写入领先未在本窗口
复现，不能将旧窗口的写入最好值与本窗口读取组成新的比较。
所有轮次 Put/Get 均为 4512/4516；R12 Delete 3148，其余 4512，删除工作量
不相等，不计算删除倍数。Metadata 16075/16076、FUSE 次数也略异。
JuiceFS cache=0，Cache 读写均 0 次，表示未测试，不是零耗时。

参数沿用[标准配置对照](juicefs-benchmark-comparison-20261012-1227.md)：
8 PG/3 副本、4 threads、每线程 512 MiB、1000×128 KiB、bench block 1 MiB、
format block 4 MiB，无压缩/cache，关闭额外 profile/SDK metrics/iostat，保留
常驻指标和 1 秒采样。Omni/RADOS 两个冻结 JuiceFS 二进制均与该报告相同。
同 Docker VM 各 3 MON、3 OSD、Redis、client，不是 3 台物理机；
RADOS 是 Ceph 16.2.15 FileStore AMD64 仿真，Omni 原生 ARM64，CPU/
缓存预算未完全归一化，未清宿主页缓存。不能据此宣称优于现代原生 BlueStore。

## 恢复检查与资源

撤回后定向单测重新通过。保留的唯一测试实现改进是 SDK E2E 使用非均匀
4 MiB 内容，以及全 OSD 重启后同时验证 4 KiB 和 1 MiB+19 的跨边界范围，
防止相同填充字节掩盖偏移错误。真实恢复门禁结果见下表。
候选没有运行完整真实恢复矩阵，不沿用原版门禁冒充候选认证。

撤回后的 `make integration-omnistore` 已全部完成，退出 0；明确启用
interrupt=1、跳过镜像和二进制构建阶段，使用上面恢复一致的 6a82fed 产物：

| 场景 / run-id | 结果 |
| --- | --- |
| 20261012-134007-24700 | 初始 8 PG Mutable + 2 PG Immutable SDK；必需 follower SIGKILL 后 Put 安全拒绝；三 OSD 原卷强杀重启后非均匀 4 MiB 全内容、大小范围、独立缓冲区及墓碑校验通过 |
| 20261012-134220-25347 | 独立 1 PG/三副本、每 OSD 1 GiB 的真实 ENOSPC；236 个 durable ACK 和墓碑在全节点强杀重启后逐个正确；16 个全新 ID 被拒绝且不误报永久删除 |
| omnistorage-startup-20261012-134329-24695 | 双 Reactor mkfs、真实 iobuf 不足干净退出 244、同设备重开，以及 OCF 内存压力失败/禁用 cache 后格式化均通过 |

这是原版恢复门禁，不是已撤回候选的故障认证。没有执行全量 JuiceFS
integration 或新的完整 robustness 故障矩阵；上面的六轮是 performance bench。
全部临时集群与私有卷已清理，六个用户容器仍在运行，磁盘剩余约 88 GiB。
本轮没有提交 Git commit。

实验驱动、源码归档和构建日志位于 `tests/results/writer-checksum/`；
逐轮日志为 `tests/results/read-diagnosis/comparison-{R11,M3,W1,W2,M4,R12}.log`。
六轮 benchmark 和诊断临时集群已逐套清理，未拉取或构建 Docker 镜像，
未删除用户容器、用户卷或共享依赖缓存；宿主空闲约 88 GiB。
