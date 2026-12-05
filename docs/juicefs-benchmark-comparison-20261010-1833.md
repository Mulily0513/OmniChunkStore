# JuiceFS Immutable / RADOS 同轮对照（2026-10-10 18:33）

## 结论

`make performance-rados` 和 `make performance` 顺序完整成功，两边都有
`juicefs-bench.success` 和 `all suites passed`。本轮 Immutable 大文件写吞吐
高 66.0%，Put 平均延迟低 34.4%；大读、小文件读写、Stat、Get 仍落后。
尚未达到全面超过 RADOS 的目标。本记录是一轮配对观察，不是稳定性或统计
显著性结论，不与旧 256 MiB 样本拼接排名。

## 相同工作负载与边界

- 每边 3 Monitor/MON、3 OSD、Redis 元数据、1 JuiceFS 客户端，顺序启动全新
  临时集群，前一套清理后才启动后一套。
- 8 PG、3 副本；4 threads，每线程 512 MiB 大文件、1000 个 128 KiB 小文件。
- JuiceFS format block 4 MiB，bench block 1 MiB，compression none，cache-size 0。
  未清除宿主内核页缓存；Cache 测试计数为 0，不能记成已验证缓存性能。
- Omni 使用 Immutable Pool/PutChunk，不走 WriteAt/Multi-Raft；SPDK io_uring，
  每 OSD 1 Reactor、24 GiB 稀疏设备，SDK 每 OSD 4 连接。
- 配对关闭 perf/pprof 和 SDK metrics；Omni 常驻指标、运行采样与 SPDK 快照保留。
- 使用已有镜像，不拉取或重建镜像。RADOS 镜像配置固定为 Ceph demo
  `sha256:659d544229628da837210a566b09455d749f94b74198fd6b37a963770b5b9828`，
  默认 linux/amd64；Omni 为 ARM64 原生。没有对齐 CPU quota/cpuset，不能视为
  原生同架构、同缓存条件的最终产品对标。本轮日志未重新记录 Ceph 服务端
  version/objectstore，因此不把之前探测到的 FileStore 版本写成此次实测值。
- Ceph 日志确认 pool size=3、min_size=2、pg_num=8、pgp_num=8。min_size 不代表
  健康时每次写入只等待两个副本。Omni 仍保持固定必需副本 durable ACK 语义。

## 结果

| 项目 | Omni Immutable | Ceph RADOS | 本轮观察 |
| --- | ---: | ---: | --- |
| 大文件写 | 263.62 MiB/s | 158.81 MiB/s | Omni 高 66.0% |
| 大文件读 | 1707.89 MiB/s | 1972.48 MiB/s | Omni 低 13.4% |
| 小文件写 | 406.1 files/s | 477.5 files/s | Omni 低 15.0% |
| 小文件读 | 1425.6 files/s | 2658.2 files/s | Omni 低 46.4% |
| Stat | 16380.6 files/s | 24866.9 files/s | Omni 低 34.1% |
| FUSE operation | 0.73 ms/op | 0.88 ms/op | Omni 延迟低 17.0% |
| Update meta | 0.51 ms/op | 0.44 ms/op | Omni 延迟高 15.9% |
| Put Object | 39.12 ms/op | 59.60 ms/op | Omni 延迟低 34.4% |
| Get Object | 4.70 ms/op | 4.33 ms/op | Omni 延迟高 8.5% |
| Delete Object | 1.77 ms/op，4512 次 | 8.60 ms/op，2444 次 | 工作量不同，不判胜负 |
| Cache 写/读 | 0 次 | 0 次 | 未测 |

两边 Put/Get 计数均为 4512/4516；Update meta 均为 16076。
FUSE 计数分别为 97459/96626，不是独立等次数的 FUSE 微基准。
Stat/meta/FUSE 包含 Redis、内核和客户端调度，不能直接归因于存储后端。
对象延迟是混合大小整轮平均值，不是固定块大小的独立测试。

bench 本身用时：Omni 25.7 秒，RADOS 26.1 秒，不含建群/编译。
bench 输出客户端 CPU：58.7%/46.1%；Memory：149.8/860.8 MiB，
Memory 不是全程峰值，更不是整个集群内存。

## 可追溯证据

- RADOS：`20261010-183313-60466`，
  [完整 bench](../tests/results/20261010-183313-60466/test-suite.log)，
  [完整运行日志](../tests/results/mon-timer-rados-pair.log)。
- Omni：`20261010-183414-60901`，
  [完整 bench](../tests/results/20261010-183414-60901/test-suite.log)，
  [完整运行日志](../tests/results/mon-timer-omni-pair.log)，
  [服务端阶段指标](../tests/results/20261010-183414-60901/performance-summary.txt)。
- Omni JuiceFS SHA-256：
  `55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`。
- RADOS JuiceFS SHA-256：
  `2c33555377f45b84c83087cfa8602ff1b73a307b91a078252fe2f46e8ddb23ea`。
- ChunkServer 定时 poller 候选 SHA-256：
  `b085ad059ad336293404d738ee7e39bdd2c8352f6b49020515052e8c910b847d`。
  原生 perf 证据、候选/基线复测与真实恢复门禁见
  [本轮性能定位记录](immutable-native-profile-20261010.md)。

运行后确认两套项目的私有卷均不存在，无残留性能任务/容器；保留六个用户
容器和共享缓存。宿主可用约 97 GiB。删除的是临时测试集群数据，不是用户数据。
