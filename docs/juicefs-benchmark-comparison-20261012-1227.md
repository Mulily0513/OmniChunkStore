# JuiceFS Immutable / RADOS 标准配置对照（2026-10-12 12:27）

## 结果

RADOS → Omni → Omni → RADOS 四轮官方 bench 均通过，临时集群逐套清理。
使用正式 Make targets、仓库里的标准测试 Compose/JSON，而非私有配置文件。
本次测量显式启用已经通过恢复门禁的 uring CQ interrupt 候选。随后标准配置
网络隔离恢复通过，JuiceFS performance 入口默认启用该模式，可通过
`OMNISTORE_PERF_INTERRUPT_MODE=0` 关闭；其他应用部署仍默认 poll 模式。
完整方案、恢复证据与旧/新同配置对照见
[CQ 实验与验证](immutable-uring-cq-20261012.md)。

本窗口大写、小写和混合操作延迟领先；小读基本持平，大读和 Stat 仍落后。
**全面超过 RADOS 的目标未达成。** 两个样本不能证明统计显著性，不与其他
时间窗口的最好成绩拼接。Stat、FUSE、Metadata 涉及 JuiceFS、Redis、内核和
调度，不能把其差异全部归因于对象存储。

| 项目 | Omni Immutable 两轮均值 | Ceph RADOS 两轮均值 | 本窗口对比 |
| --- | ---: | ---: | --- |
| 大文件写 MiB/s | 397.57 | 299.64 | Omni 高 32.7% |
| 大文件读 MiB/s | 1771.42 | 2140.97 | Omni 低 17.3% |
| 小文件写 files/s | 662.60 | 416.30 | Omni 高 59.2% |
| 小文件读 files/s | 3015.00 | 3024.05 | 接近，Omni 低 0.3% |
| Stat files/s | 26033.00 | 26843.00 | Omni 低 3.0% |
| FUSE ms/op | 0.430 | 0.645 | Omni 低 33.3% |
| Metadata ms/op | 0.345 | 0.520 | Omni 低 33.7% |
| Put Object ms/op | 25.820 | 34.985 | Omni 低 26.2% |
| Get Object ms/op | 3.195 | 4.375 | Omni 低 27.0% |
| Delete Object ms/op | 1.460 | 4.340 | 仅参考，异步清理次数不完全相同 |
| JuiceFS Cache 写/读 | 0 次 | 0 次 | 关闭，未测试 |

Put/Get 是多阶段、混合大小对象统计，不是独立 RPC 微基准，也不能替代
各文件读写吞吐。R9 Delete 4492 次，其余 4512；R10 Metadata 16076 次，
其余 16075。所有轮次 Put 4512 / Get 4516 次，FUSE 次数也不同。

## 全部原始样本

| 顺序 / run-id | 大写 MiB/s | 大读 MiB/s | 小写 files/s | 小读 files/s | Stat files/s | Put ms/op | Get ms/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| R9 / 20261012-122400-11084 | 334.29 | 2273.80 | 477.8 | 3068.1 | 27400.7 | 29.94 | 4.14 |
| M1 / 20261012-122448-11504 | 389.86 | 1801.73 | 649.9 | 3053.5 | 23750.6 | 26.38 | 3.46 |
| M2 / 20261012-122608-12422 | 405.28 | 1741.11 | 675.3 | 2976.5 | 28315.4 | 25.26 | 2.93 |
| R10 / 20261012-122727-13331 | 264.98 | 2008.14 | 354.8 | 2980.0 | 26285.3 | 40.03 | 4.61 |

各目录的 `test-suite.log` 有官方完整表，`juicefs-bench.success` 确认成功。
驱动日志 `tests/results/native-cq/standard-comparison.log`，逐轮入口日志
`tests/results/read-diagnosis/comparison-{R9,M1,M2,R10}.log`。
未对仍运行的脚本或二进制做替换，没有重启未完成的任务。

## 固定参数与公平性限制

- 正式入口 `make performance` / `make performance-rados`，显式固定下面的
  工作量，不是完全不带环境变量的默认负载成绩。
- 同一 Docker VM；两边各 3 MON/Monitor、3 OSD、Redis、JuiceFS client，
  共 8 个常规服务容器，不是三台独立物理服务器。
- 8 PG、3 副本；RADOS size=3/min_size=2。Omni Immutable 不经过 Multi-Raft，
  保留完整 SHA256、全部必需副本持久 ACK、fdatasync、状态顺序及墓碑。
- 相同 JuiceFS checkout、Go 1.25.10，不同后端链接。4 workers，
  每线程 512 MiB 大文件、1000×128 KiB 小文件；format block 4 MiB、
  bench block 1 MiB；cache=0、无压缩、writeback/prefetch 关闭。
- Omni 标准 JSON：uring、OCF=0、SPDK 2048 MiB/OSD、1 Reactor/OSD，
  核 0/1/2、SDK 每 OSD 4 连接、24 GiB 稀疏设备；interrupt=1。
  该内存预算与此前实验私有 JSON 的 2560 MiB 不同，不拼成同配置 A/B。
- 关闭额外 perf/pprof/SDK metrics/iostat，保留常驻指标和 1 秒集群采样。
  未清宿主/Docker VM 页面缓存，不是严格冷缓存 benchmark。
- Ceph 16.2.15 Pacific、FileStore、AMD64 仿真；Omni 原生 ARM64。
  CPU quota/cpuset 与总缓存预算尚未完全归一化。不能由本开发环境结果
  宣称优于现代原生 BlueStore，也不能将容器数量相同等同于绝对公平。

## 当前版本与后续

ChunkServer SHA256：
`6a82fed10efca2e91c4aba474f4eae2f36c1d0314f818972655ead212220fedb`。
Omni JuiceFS：`55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`。
RADOS JuiceFS：`2c33555377f45b84c83087cfa8602ff1b73a307b91a078252fe2f46e8ddb23ea`。

下一步仍以大文件读为重点，使用已经采到的 SHA/内核复制 CPU 热点和
服务端阶段指标推进；双 Reactor 没有改善大读，因此不改其默认值。
不通过跳过完整校验、异步成功 ACK 或减少必需副本换取成绩。

最终 unset interrupt 开关后的入口验证 `20261012-123408-15165` 完整通过，
三 OSD 实际运行于 interrupt mode；它不是新的 RADOS 配对，不并入本表。
标准配置的网络隔离恢复 `20261012-122952-13880` 验证 2820 条历史通过。
本轮没有拉镜像或重建 Docker 镜像，临时集群/私有卷都已清理；保留六个
用户容器及共享缓存，宿主剩余约 89 GiB。
