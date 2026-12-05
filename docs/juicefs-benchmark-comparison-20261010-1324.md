# JuiceFS Immutable / RADOS 同轮对照（2026-10-10 13:24）

## 结论

两边完整 bench 均成功，有 success marker 和 all suites passed，临时项目
均已清理。本轮 Omni 大文件写入高 34.8%、Put 均值延迟低 11.2%；大读、
小文件读写、Stat 和 Get 仍落后。没有达到全面超过 RADOS 的目标。
仅一轮顺序配对，不能宣称统计显著性，也不与旧版本样本合并计算排名。

## 参数与版本

- 两边各 3 Monitor/MON、3 OSD、1 Redis、1 JuiceFS 客户端，8 个运行容器。
- 两边 8 PG、3 副本；4 threads，每线程 256 MiB 大文件、1000 个 128 KiB 小文件。
- 同一旁边 JuiceFS 源码，format block 4 MiB、bench block 1 MiB、compression none，
  trash-days 0、JuiceFS cache-size 0、SKIP_DROP_CACHES=true。
- Omni 是 Immutable Pool/PutChunk，不走 Mutable/WriteAt/Multi-Raft 数据路径。
  SPDK io_uring/O_DIRECT、1 Reactor/OSD、SDK 4 连接/OSD、24 GiB 稀疏设备/OSD。
- 对比关闭 SDK metrics/pprof；Omni 保留常驻服务端指标、运行采样和 SPDK 快照。
- 使用已有本地镜像，没有拉取或重建镜像。两套集群顺序运行，不并存。
- ChunkServer SHA-256：`16f37596b7d7a1fe09e478bfea82555eb4c6abeeb9b8b4223be0afe95e150222`。
- Omni JuiceFS SHA-256：`55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`
  （冻结 `build/bin/juicefs-native-decode-candidate`）。
- RADOS JuiceFS SHA-256：`2c33555377f45b84c83087cfa8602ff1b73a307b91a078252fe2f46e8ddb23ea`
  （同源代码、`-tags ceph`）。

本次保留生成式 Go protobuf 编解码、SDK ReadAt/ReadChunkInto、有限闲置
wire/Put 缓冲区和编码前 RPC 准入；撤回导致高终点 RSS 的 adapter 读缓冲池。
调整与失败样本见 [读解码实验记录](immutable-read-decode-20261010.md)。

## 原始结果

- RADOS：`20261010-132446-16112`，[完整 bench](../tests/results/20261010-132446-16112/test-suite.log)。
- Omni：`20261010-132537-16591`，[完整 bench](../tests/results/20261010-132537-16591/test-suite.log)。

| 项目 | Omni Immutable | Ceph RADOS | 本轮观察 |
| --- | ---: | ---: | --- |
| 大文件写 | 375.18 MiB/s | 278.40 MiB/s | Omni 高 34.8% |
| 大文件读 | 1455.40 MiB/s | 2704.74 MiB/s | RADOS 1.86× |
| 小文件写 | 513.4 files/s | 727.2 files/s | RADOS 1.42× |
| 小文件读 | 2158.7 files/s | 3036.4 files/s | RADOS 1.41× |
| Stat | 17008.7 files/s | 29231.4 files/s | RADOS 1.72× |
| FUSE | 0.52 ms/op | 0.46 ms/op | Omni 高 13.0% |
| Update meta | 0.52 ms/op | 0.43 ms/op | Omni 高 20.9% |
| Put Object | 16.67 ms/op | 18.77 ms/op | Omni 低 11.2% |
| Get Object | 2.69 ms/op | 1.94 ms/op | Omni 高 38.7% |
| Delete Object | 1.40 ms/op | 2.05 ms/op | 计数不同，不比较倍数 |
| Cache 写/读 | 未测 | 未测 | 两边均 0 operations |

| 工作量/客户端资源 | Omni | RADOS |
| --- | ---: | ---: |
| FUSE operations | 80944 | 80099 |
| Update meta operations | 16043 | 16043 |
| Put/Get operations | 4256/4260 | 4256/4260 |
| Delete operations | 4256 | 4253 |
| bench 用时（不含建群/编译） | 17.8 s | 14.1 s |
| 客户端 CPU（bench 输出） | 70.6% | 81.3% |
| 客户端 Memory（bench 终点，非峰值） | 172.9 MiB | 793.4 MiB |

对象操作延迟是整轮直方图差分均值，混合大小，不是独立固定块压测。
异步 Delete 的次数不同，不能据延迟宣称等工作量胜出。
Stat/meta/FUSE 涉及 Redis、内核和客户端调度，不能直接归因于 ChunkServer。

## 性能探测证据与后续方向

普通 Omni 轮次三 OSD 指标 sum/count 加权（完整 4 MiB 对象）：

| 阶段 | 均值 ms | 样本数 |
| --- | ---: | ---: |
| read backend_io | 6.817615 | 260 |
| read checksum | 2.652604 | 260 |
| read response_copy | 0.645398 | 256 |
| read buffer_allocate | 0.008485 | 260 |
| TCP response_serialize（编码后 gt_4m） | 0.011802 | 252 |

backend_io 包括队列与完成等待，不是纯盘延迟；阶段可能重叠、样本边界不同，
不相加作为单请求耗时。当前序列化复制已很小，优先继续调查 Reactor 上
同步 SHA-256、后端读取完成等待和返回复制，而非继续按猜测调整 Raft。

独立诊断 `20261010-132659-17662` 不参与上表比较。Go CPU profile 中
ReadReply.Unmarshal 累计 0.15 s / 12.68 s（1.18%）；虽然分配约 1.52 GiB，
不能以分配比例声称它占据大部分耗时。终点内存约 170.1 MiB，GC 后 heap
约 39.48 MiB，但 VmHWM 约 983.1 MiB，瞬时内存峰值尚不能忽略。

## 正确性门禁和限制

当前 SDK 的真实门禁：`20261010-132833-18892` 验证副本缺失拒绝成功 ACK、
三 OSD crash/restart 后 4 MiB 数据、范围读、ReadChunkInto 所有权和墓碑恢复；
`20261010-133030-19451` 验证实际 ENOSPC 后全部 236 个 durable ACK 与墓碑恢复；
`omnistorage-startup-20261010-133134-18887` 验证真实 iobuf 不足预期退出 244，
同设备两个 shard 重开成功。SDK 全部 race 与 adapter 定向 race 已通过。
没有更改 checksum、fdatasync、Flush、全固定副本 ACK、tombstone 或 ID 不复用。
最终完整 JuiceFS 集成与完整故障矩阵仍需在选定最终优化组合后执行。

这是同一 ARM64 Docker VM、未统一资源配额、保留六个用户容器的对照。
Ceph 服务端使用配置锁定的 AMD64 demo 镜像（此前确认 Pacific/FileStore），
Omni 为 ARM64/SPDK；本轮没有重做 Ceph 二进制版本和 local type 读取。
没有清除宿主页缓存，FileStore 页缓存与 O_DIRECT 不是同一缓存路径。
Ceph size=3/min_size=2；Omni 仍要求全部固定副本 durable ACK。
因此不是标准三台物理机器/BlueStore 的最终公平产品结论。

本轮项目容器和临时卷已全部删除，仅保留共享依赖缓存和原始结果，
清理后宿主可用约 98 GiB。未修改或清理六个用户容器的数据。
