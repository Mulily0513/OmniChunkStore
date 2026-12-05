# JuiceFS Immutable / RADOS 配对对照（2026-10-11 16:01）

## 结论

本轮缓存候选的大文件写和 Put 平均延迟优于 RADOS；小读仍低 9.6%，
大读低 37.0%，小写低 30.0%，尚未达到全面超过 RADOS 的目标。
这是单轮顺序配对观察，不是统计显著结论，不拼接旧轮最佳值。

## 条件与限制

- 顺序执行 `make performance-rados`、`make performance`，各自全新临时
  集群，前一套删卷结束后才启动后一套；均完整通过且清理。
- 每边 3 Monitor/MON、3 OSD、Redis、1 JuiceFS client；都在同一 Docker VM，
  不是三台物理机器。六个既有用户容器未停止。
- 8 PG、3 副本、4 bench threads；每线程大文件 512 MiB、小文件 1000 个
  128 KiB；format block 4 MiB、bench block 1 MiB、compression none。
- JuiceFS cache-size 0、writeback/prefetch 关闭；未清宿主页缓存。
  perf/pprof、SDK metrics 和 native iostat 诊断关闭；既有常驻指标仍存在。
- Omni Immutable 不走 Multi-Raft，1 Reactor/OSD、4 SDK 连接/OSD、24 GiB
  稀疏设备；原生 OCF `wt`、每 OSD 512 MiB RAM cache、64 KiB cache line、
  2560 MiB SPDK 内存预算。该功能仍显式 opt-in，默认构建/配置均关闭。
- RADOS 固定已有 demo 镜像
  `sha256:659d544229628da837210a566b09455d749f94b74198fd6b37a963770b5b9828`，
  部署脚本显式配置 FileStore，利用内核页缓存；本轮未重新查询服务端版本。
  RADOS 为 AMD64、Omni 为 ARM64，没有对齐 CPU quota/cpuset 或整体缓存预算。
  因此不是同架构、同缓存预算的最终产品对标，更不代表现代原生 BlueStore。
- 两边均保留原有持久化设置。Ceph size=3、min_size=2 不代表健康状态只确认
  两个副本；Omni all-required-replica ACK、SHA、真实 Flush 和墓碑没有减弱。

## 完整结果

| 项目 | Omni 缓存候选 | RADOS | 本轮观察 |
| --- | ---: | ---: | --- |
| 大文件写 | 380.14 MiB/s | 319.80 MiB/s | Omni 高 18.9% |
| 大文件读 | 1488.34 MiB/s | 2362.61 MiB/s | Omni 低 37.0% |
| 小文件写 | 389.4 files/s | 556.1 files/s | Omni 低 30.0% |
| 小文件读 | 2439.4 files/s | 2697.0 files/s | Omni 低 9.6% |
| Stat | 18370.6 files/s | 29627.4 files/s | Omni 低 38.0% |
| FUSE operation | 0.60 ms/op | 0.53 ms/op | Omni 延迟高 13.2% |
| Update meta | 0.59 ms/op | 0.48 ms/op | Omni 延迟高 22.9% |
| Put Object | 29.21 ms/op | 32.04 ms/op | Omni 延迟低 8.8% |
| Get Object | 3.49 ms/op | 3.14 ms/op | Omni 延迟高 11.1% |
| Delete Object | 1.69 ms/op，4512 次 | 2.72 ms/op，4510 次 | 仅参考混合清理阶段 |
| Cache 写/读 | 0 次 | 0 次 | 未测，不能判胜负 |

Put/Get 计数两边均为 4512/4516，meta 均为 16075。FUSE 计数
97367/96843，不是独立等次数的 FUSE 微基准；Stat/meta/FUSE 包括 Redis、
内核与客户端调度，不能全部归因于存储后端。对象耗时是混合大小的整轮均值。
JuiceFS 的 Cache 行为 0 不等于后端 OCF 无命中，这两层缓存必须区分。

bench 用时 Omni 23.7 秒、RADOS 19.6 秒（不含建群/编译）。bench 报告客户端
CPU 68.5%/73.2%、Memory 154.4/885.1 MiB，均不是整个集群资源消耗或峰值。

## 证据与恢复门禁

- RADOS：`20261011-160102-60685`，
  [bench 原始日志](../tests/results/20261011-160102-60685/test-suite.log)，
  [运行日志](../tests/results/ocf-rados-normal-pair.log)。
- Omni：`20261011-160159-61101`，
  [bench 原始日志](../tests/results/20261011-160159-61101/test-suite.log)，
  [运行日志](../tests/results/ocf-omni-normal-pair.log)。
- ChunkServer SHA-256：
  `87fa23d0dd4137abf4b9c633a8bbe1e4aa9dab4ee1a5c6b10a00c7d66bab0075`。
- Omni JuiceFS SHA-256：
  `55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`。
- RADOS JuiceFS SHA-256：
  `2c33555377f45b84c83087cfa8602ff1b73a307b91a078252fe2f46e8ddb23ea`。
- 同一候选已通过 `make integration-omnistore`：必需副本离线安全拒绝、
  全 OSD SIGKILL 后读/范围/墓碑恢复、真实 ENOSPC 后全部 236 个 durable ACK
  和墓碑恢复、双 Reactor/iobuf 负例、OCF 低内存负例。详见
  [读路径、缓存和恢复实验](immutable-read-admission-and-cache-20261010.md)。

本轮未执行完整 JuiceFS 集成或完整 robustness 网络/存储故障矩阵，也未验证
整机断电。OCF 模块通过既有 SPDK 依赖树增量构建、链接并运行验证；新加入的
全新环境 managed-dependency 从零构建链尚未验证，不宣称 CI 全链路已就绪。
临时集群和其私有卷均清理；未全局 prune、未删除共享缓存或用户容器。
