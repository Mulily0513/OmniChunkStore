# JuiceFS / Immutable 与 RADOS 固定版本对照（2026-10-08 11:41）

## 结论

固定当前版本，按 Omni → RADOS 顺序交替执行三组，共六轮，
全部有 `juicefs-bench.success` 和 `all suites passed`。
大文件写入和 Put 延迟的三轮中位数领先，小文件写入接近，
大文件读、小文件读和 Stat 仍落后，**没有达到所有项目超过 RADOS 的目标**。

本轮没有修改被测源代码。比较的是当前组合，不与旧版本、开启 pprof /
SDK metrics 的诊断轮次混合，也不能用此对照单独归因某个优化的收益。

## 固定配置和产物

- 当前 ChunkServer SHA-256：
  `a84d6ee9755053163278659f7fed6688d0fb384e9b52120525aedaabdf763df3`。
  包含跨 cluster 并发读。
- JuiceFS Omni 适配源 SHA-256：
  `67566d9278ba98cf133f2bce699272ca3636b2c6bacf8a591625e0724fa125f6`；
  对应测试源：
  `2cc3215d970eedc434b5f6313e673215fb7ce25f52859339aee9218134bcc447`。
  包含标准 Go sync.Pool 的 Put 临时缓冲复用，未修改 JuiceFS 核心。
- 两端均使用旁边同一 JuiceFS 源码，在容器内构建；RADOS 使用 ceph build tag。
  两个 JuiceFS client 镜像均为 ARM64。
- Omni：Immutable Pool，8 PG / 3 固定副本，每 OSD 1 Reactor、
  24 GiB 稀疏设备，SDK 每 OSD 4 个连接。不走 Multi-Raft。
- RADOS：8 PG / size=3 / min_size=2；运行时实查 Ceph 16.2.15 Pacific，
  FileStore，AMD64 镜像在 ARM64 Docker Desktop 下仿真执行。
- 每端运行时为 3 MON + 3 OSD + 1 Redis + 1 JuiceFS，共 8 容器；
  RADOS 另有完成后退出的 bootstrap 初始化容器。
- 同一 benchmark：4 threads，每线程 256 MiB 大文件、1000 个 128 KiB
  小文件；总计约 1 GiB 大文件和 500 MiB 小文件；bench block=1 MiB，
  JuiceFS format block=4 MiB，compression=none，cache-size=0。
- SDK metrics / profiling 关闭；Omni 原有阶段 metrics 每秒采样，
  额外采集原生 SPDK before/after 快照。该快照区间含 format / mount /
  cleanup，不是纯 bench，也不是纯物理介质延迟。
- 每轮新临时集群，前轮清理结束才启动后一轮。复用镜像，
  `OMNISTORE_TEST_BUILD=0 OMNISTORE_TEST_BUILD_IMAGES=0`，
  未拉取或重建 Docker 镜像。

运行顺序和原始记录：

1. Omni Immutable：[20261008-114126-74742](../tests/results/20261008-114126-74742/test-suite.log)
2. RADOS：[20261008-114254-75869](../tests/results/20261008-114254-75869/test-suite.log)
3. Omni Immutable：[20261008-114345-76298](../tests/results/20261008-114345-76298/test-suite.log)
4. RADOS：[20261008-114511-77432](../tests/results/20261008-114511-77432/test-suite.log)
5. Omni Immutable：[20261008-114559-77858](../tests/results/20261008-114559-77858/test-suite.log)
6. RADOS：[20261008-114727-79038](../tests/results/20261008-114727-79038/test-suite.log)

## 三轮中位数

吞吐越高越好，延迟越低越好。倍率按中位数计算，
不是挑每个项目的最好一轮，也不是三轮倍率的中位数。

| 项目 | Omni Immutable | Ceph RADOS | 数值对比 |
| --- | ---: | ---: | --- |
| 大文件写入 MiB/s ↑ | 469.12 | 331.51 | Omni 1.42× |
| 大文件读取 MiB/s ↑ | 1813.04 | 2408.70 | RADOS 1.33× |
| 小文件写入 files/s ↑ | 549.3 | 568.4 | 接近；Omni 低 3.4% |
| 小文件读取 files/s ↑ | 2147.9 | 3277.7 | RADOS 1.53× |
| Stat files/s ↑ | 16222.9 | 27706.1 | RADOS 1.71× |
| FUSE ms/op ↓ | 0.49 | 0.49 | 相同显示值 |
| 元数据更新 ms/op ↓ | 0.46 | 0.44 | Omni 高 4.5% |
| Put Object ms/op ↓ | 13.82 | 18.16 | Omni 低 23.9% |
| Get Object ms/op ↓ | 2.32 | 2.16 | Omni 高 7.4% |
| Delete Object ms/op ↓ | 1.14 | 2.01 | 仅参考：执行次数不完全一致 |
| Cache 写 / 读 | 0 operations | 0 operations | 未实际测试，不计为通过或打平 |

## 六轮完整数值

| 项目 | Omni 1 | RADOS 1 | Omni 2 | RADOS 2 | Omni 3 | RADOS 3 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 大文件写入 MiB/s ↑ | 406.90 | 331.51 | 469.12 | 350.02 | 480.44 | 279.56 |
| 大文件读取 MiB/s ↑ | 1644.55 | 1612.89 | 1813.04 | 2603.50 | 1984.72 | 2408.70 |
| 小文件写入 files/s ↑ | 532.7 | 596.1 | 549.6 | 568.4 | 549.3 | 509.8 |
| 小文件读取 files/s ↑ | 2214.2 | 3277.7 | 1703.0 | 3361.9 | 2147.9 | 2585.2 |
| Stat files/s ↑ | 16222.9 | 27706.1 | 19630.2 | 30345.7 | 8468.6 | 27417.9 |
| FUSE ms/op ↓ | 0.50 | 0.48 | 0.49 | 0.49 | 0.49 | 0.58 |
| 元数据更新 ms/op ↓ | 0.46 | 0.45 | 0.46 | 0.44 | 0.46 | 0.42 |
| Put Object ms/op ↓ | 15.57 | 18.16 | 13.82 | 17.72 | 13.67 | 20.76 |
| Get Object ms/op ↓ | 2.36 | 2.16 | 2.32 | 2.13 | 2.17 | 2.43 |
| Delete Object ms/op ↓ | 1.14 | 2.01 | 1.00 | 2.12 | 1.14 | 1.61 |

保留所有慢样本。特别是第三轮 Omni Stat 降至 8468.6 files/s；
第一轮 RADOS 大文件读仅 1612.89 MiB/s，后两轮为 2603.50 和 2408.70。
因此三轮只是当前本机观察，不是统计显著性证明。

| 后端 / 轮次 | Put 次数 | Get 次数 | Delete 次数 | Update meta 次数 |
| --- | ---: | ---: | ---: | ---: |
| Omni 1 | 4256 | 4260 | 4256 | 16043 |
| RADOS 1 | 4256 | 4260 | 4255 | 16043 |
| Omni 2 | 4256 | 4260 | 4256 | 16043 |
| RADOS 2 | 4256 | 4260 | 4256 | 16043 |
| Omni 3 | 4256 | 4260 | 4210 | 16043 |
| RADOS 3 | 4256 | 4260 | 4256 | 16043 |

Put/Get 次数全部相同。Delete 在 RADOS 第一轮少 1 次，
Omni 第三轮少 46 次；不把异步清理计数不同的 Delete 中位数解释为
严格同工作量的领先。FUSE 汇总操作数量也略有差异。

## 阶段指标和后续方向

三 OSD 按 sum/count 汇总，分对象大小；以下是完成等待的均值，
可能包含队列 / poll 等待，不能当作纯盘延迟，嵌套阶段不能简单相加。

| Omni 轮次 | 4 MiB backend read ms | 小对象 backend read ms | 4 MiB backend write ms | 4 MiB data Flush 等待 ms |
| --- | ---: | ---: | ---: | ---: |
| 1 | 5.3129 | 0.2601 | 25.1638 | 38.8650 |
| 2 | 4.7649 | 0.3622 | 27.5068 | 24.9396 |
| 3 | 5.1111 | 0.2706 | 22.9602 | 23.7079 |

每轮大对象读 260 次，小对象读 4001 次；
大对象写 / data Flush 各 768 次（256 对象 × 3 副本）。
原始计数与按大小的阶段数据在每轮 `performance-summary.txt`。

下一优先级应对准仍落后的读取链路，进一步按对象大小区分 SDK
连接池排队、网络接收、Protobuf 解码和 ChunkServer 校验 / 返回等待，
避免拿混合大小的 Get 均值推断大文件读瓶颈。
本地 SPDK 源码证实 write 与之前的 read 一样按 cluster 串行，
可作为后续独立实验，但当前没有修改写路径，更没有取消 Flush。
Stat / 元数据更新主要涉及 JuiceFS / Redis / 主机调度，
不能仅依据这张表归咎于 Immutable 数据后端。

## 正确性和可比性边界

- 本轮只运行性能入口，不把 bench 成功当成故障恢复测试通过。
  并发读候选此前已通过原卷 SIGKILL 恢复、满盘后的 236 个完整 4 MiB ACK
  校验及网络隔离场景；Put 缓冲复用已通过 race / 生命周期定向测试。
  当前最终组合仍需最后的 JuiceFS 集成与恢复门禁，详见
  [并发读实验记录](immutable-cluster-read-20261008.md)。
- 全固定副本 durable ACK、data Flush → PREPARED → PUBLISHED 的持久化顺序、
  SHA-256 校验和 durable tombstone 均未降低。
- Ceph 为旧版 FileStore + AMD64 仿真，Omni 为原生 ARM64 SPDK io_uring
  O_DIRECT。双方 JuiceFS 缓存关闭，但没有清空 kernel / Ceph 缓存，
  **cache-size=0 不等于冷读**。这是本机现有环境对照，不是标准
  ARM64 BlueStore 三物理节点的公平产品结论。
- 同一 Docker Desktop VM，11 vCPU，约 23.4 GiB 内存；
  两端容器 CPU / 内存配额未统一，用户的六个后台容器保留。
  三轮中位数不能消除资源干扰和体系架构差异。
- Ceph min_size=2 与 Omni 固定全三副本 ACK 的故障可用性策略不同，
  不通过降低 Omni ACK 门槛来取得性能数字。

## 清理

六轮各自临时项目的容器和非外部数据卷均已移除，实查没有遗留对应 run-id
的卷，只保留原始结果。用户六个原有运行容器未变。
主机剩余约 102 GiB，本轮未增加 BuildKit 构建任务。

