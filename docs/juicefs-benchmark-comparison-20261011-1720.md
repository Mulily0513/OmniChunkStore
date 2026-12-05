# JuiceFS Immutable / RADOS 紧邻复测（2026-10-11 17:20）

## 结论

本轮保留版本的 Immutable + OCF 候选仍整体落后 RADOS，没有全面超越。
此前 16:01 一轮的大写/Put 优势没有在这次复测中保持，不能用旧轮最佳值
替换当前结果。单机 Docker 的短时 bench 波动明显，尚不是统计显著结论。

## 条件

- 顺序完整执行 `make performance-rados`、`make performance`，全新临时
  集群，前一套清理后启动后一套，没有复用数据卷或同时运行两套集群。
- 两边 3 Monitor/MON、3 OSD、1 Redis、1 JuiceFS client，8 PG、3 副本，
  4 threads；每线程 512 MiB 大文件、1000 × 128 KiB 小文件；format
  block 4 MiB、bench block 1 MiB、无压缩，JuiceFS cache-size 0。
- 没有主动清宿主页缓存；额外 perf/pprof、SDK metrics、native iostat
  关闭。Omni 既有常驻阶段 metrics 和运行期采样仍启用。
- Omni 使用 Immutable（不走 Multi-Raft），1 Reactor/OSD、4 SDK
  连接/OSD、24 GiB 稀疏设备、原生 OCF wt 512 MiB/OSD、64 KiB line，
  SPDK 内存预算 2560 MiB。OCF 是显式 opt-in 的候选，不是默认开启。
- RADOS 固定本地 demo 镜像 digest
  `sha256:659d544229628da837210a566b09455d749f94b74198fd6b37a963770b5b9828`。
  本次 OSD 日志确认 Ceph 16.2.15 Pacific，使用 FileStore；服务端 AMD64，Omni
  ARM64，未对齐 CPU quota/cpuset/整体缓存预算。两边在同一个 Docker VM，
  不是三台物理主机，也不代表现代同架构 BlueStore 的公平产品结论。

## 完整本轮结果

| 项目 | Omni Immutable + OCF 候选 | Ceph RADOS | 本轮差距 |
| --- | ---: | ---: | --- |
| 大文件写 | 255.77 MiB/s | 276.89 MiB/s | Omni 吞吐低 7.6% |
| 大文件读 | 1633.79 MiB/s | 2882.62 MiB/s | Omni 吞吐低 43.3% |
| 小文件写 | 389.5 files/s | 446.7 files/s | Omni 吞吐低 12.8% |
| 小文件读 | 2778.3 files/s | 3115.4 files/s | Omni 吞吐低 10.8% |
| Stat | 17229.0 files/s | 29898.5 files/s | Omni 吞吐低 42.4% |
| FUSE operation | 0.71 ms/op | 0.64 ms/op | Omni 延迟高 10.9% |
| Update meta | 0.51 ms/op | 0.44 ms/op | Omni 延迟高 15.9% |
| Put Object | 40.92 ms/op | 37.18 ms/op | Omni 延迟高 10.1% |
| Get Object | 3.84 ms/op | 2.82 ms/op | Omni 延迟高 36.2% |
| Delete Object | 3.93 ms/op，4512 次 | 6.95 ms/op，2918 次 | 混合清理且计数不同，不判胜负 |
| Cache 写/读 | 0 次 | 0 次 | 未测，不判胜负 |

bench 仅负载时间 Omni 25.0 秒、RADOS 20.6 秒，不含建群/编译。
客户端 CPU 58.1%/53.3%、Memory 154.7/815.1 MiB，不是集群整体 CPU、
内存或峰值资源。Put/Get 次数分别均为 4512/4516；Stat/meta/FUSE
同时受 Redis、客户端与内核调度影响，不能全部归因于后端。
JuiceFS Cache 的 0 次与后端 OCF/内核页缓存不是同一层概念。

## 证据与代码状态

- RADOS：`20261011-171905-79041`，
  [原始 bench](../tests/results/20261011-171905-79041/test-suite.log)，
  [启动/清理](../tests/results/vtprobe/final-rados.log)。
- Omni：`20261011-172011-79491`，
  [原始 bench](../tests/results/20261011-172011-79491/test-suite.log)，
  [启动/清理](../tests/results/vtprobe/bench-A-final.log)。
- 两轮正常退出、success marker 存在，集群和私有卷已清理；未拉镜像、
  未全局 prune、未改变六个用户容器。
- RADOS 客户端本次重新编译，实际 SHA-256 为
  `1048290f4ea550878f67d7665780c878170bfa7c8883afccfc6ed51a4728f201`；
  与 16:01 的客户端 hash 不同，不宣称两轮 RADOS 是字节级相同的冻结构建。
- Omni 使用既有 JuiceFS 二进制
  `55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`，
  ChunkServer 为
  `87fa23d0dd4137abf4b9c633a8bbe1e4aa9dab4ee1a5c6b10a00c7d66bab0075`。
- 本轮 VTProtobuf 候选已撤回；原因、五轮交替结果、源码归档和 SDK
  race 门禁见 [独立实验报告](immutable-vtprotobuf-experiment-20261011.md)。
  当前仍保留已有 native gogofast 路径，不存在为这次候选留下的 Go 版本
  升级或产品 Dockerfile 修改。
- 既有同一服务端候选的全 OSD SIGKILL、缺必需副本拒绝、ENOSPC ACK
  恢复等门禁见 [既有报告](juicefs-benchmark-comparison-20261011-1601.md)。
  此次仅重跑性能和恢复后的 SDK race，不能称为重跑了完整 robustness。

性能采样已经确认 Reactor 上的同步 SHA、socket 发送复制与客户端复制
均有开销；详见 [读阶段诊断](immutable-large-read-diagnosis-20261011.md)。
后续仍需在保持 SHA、全必需副本 durable ACK、真实 Flush 和墓碑不变的
前提下优化，并用同期对照和恢复门禁验收，而不是以单次最高分为完成标准。
