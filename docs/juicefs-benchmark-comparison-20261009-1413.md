# JuiceFS：Immutable Pool 与 Ceph RADOS 实测（2026-10-09）

## 范围

通过仓库根目录 `make performance`、`make performance-rados` 运行相同的
JuiceFS 官方 bench。各三轮，顺序为 Omni / RADOS / RADOS / Omni / Omni / RADOS。
每轮使用全新临时集群和 Redis；上一轮退出并清理后再启动下一轮。
不修改业务代码，不使用之前已撤回的独立读池或 writer 序列化实验。

本记录仅描述本机 Docker Desktop 环境，不能作为标准三台物理服务器上的
Ceph BlueStore 对比或通用产品性能承诺。六轮均已完成且通过。

## 固定配置

| 项目 | 配置 |
| --- | --- |
| 拓扑 | 3 Monitor/MON + 3 OSD + 1 Redis + 1 JuiceFS 压测客户端，两边各 8 个运行容器 |
| PG / 副本 | 两边 8 PG / 3 副本 |
| 元数据 | Redis 7 Alpine，AOF 开启，各轮新卷 |
| JuiceFS | 同一旁边源码目录；Omni 使用默认构建，RADOS 使用 ceph build tag 和原生 librados |
| 数据路径 | Omni 适配层调用 PutChunk，Pool 创建参数 mode=immutable；不是 WriteAt/Multi-Raft |
| 文件系统配置 | format block 4 MiB，compression none，trash-days 0 |
| bench 配置 | 4 threads，block 1 MiB，每线程 256 MiB 大文件、1000 个 128 KiB 小文件 |
| 总工作量 | 大文件共 1 GiB，小文件共 4000 个 / 500 MiB |
| JuiceFS 缓存 | cache-size 0，writeback / prefetch 禁用；Cache 读写计数应为 0 |
| Omni | SPDK io_uring，24 GiB 稀疏文件 / OSD，1 Reactor / OSD，SDK 共享 4 连接 / OSD |
| 观测 | SDK metrics / pprof 关闭；Omni C++ 常驻指标、运行期指标采样、SPDK before/after 只读快照保留 |
| 构建 | 使用已有本地镜像和 ChunkServer 二进制，不拉取或重建镜像；各客户端用 Go 缓存编译当前 JuiceFS |
| 清理 | 每轮删除自己项目的容器、临时数据卷和网络；保留共享构建缓存及用户的其他容器 |

等效执行参数：

```bash
export OMNISTORE_TEST_BUILD_IMAGES=0 OMNISTORE_TEST_BUILD=0
export OMNISTORE_PERF_OSD_DISK_SIZE=24G
export OMNISTORE_PERF_THREADS=4
export OMNISTORE_PERF_BIG_FILE_SIZE=256M
export OMNISTORE_PERF_SMALL_FILE_SIZE=128K
export OMNISTORE_PERF_SMALL_FILE_COUNT=1000
export OMNISTORE_PERF_CACHE_SIZE=0
export OMNISTORE_PERF_FORMAT_BLOCK_SIZE=4M
export OMNISTORE_PERF_BENCH_BLOCK_SIZE=1M
export OMNISTORE_PERF_PROFILE=0 OMNISTORE_PERF_SDK_METRICS=0
export OMNISTORE_PERF_SPDK_IOSTAT=1
export OMNISTORE_SDK_CONNECTIONS_PER_OSD=4
make performance
make performance-rados
# 后续按上述交错顺序重复，各后端共三次。
```

## 版本与比较限制

工作区有未提交改动，因此 HEAD 不是完整版本标识；同时记录实际二进制和
适配层 SHA-256。运行期间未替换它们。

- Omni HEAD：`ed31226e4d998c86664d994c08e5c93e30a58491`。
- JuiceFS HEAD：`89a55021224e99a7344a7699b3e2825497270f27`。
- ChunkServer：`8d2890893ec04269c59e6e31d114569f796c7cfb61375b99b91b3d0c348d8826`。
- JuiceFS omnistore.go：`67566d9278ba98cf133f2bce699272ca3636b2c6bacf8a591625e0724fa125f6`。
- Omni JuiceFS 镜像：`sha256:2d3055399f8e1390ff71c3a00c216559a75cccbb232eab5a99fc54a80f66b725`，ARM64。
- RADOS JuiceFS 镜像：`sha256:bebec1909afa120fdcfa6fdc98ab6725d6a2dd3ae83d84d061e92f901584531a`，ARM64。
- Ceph 服务端镜像：`sha256:5017a24398bcf336333d2e980764bb8dede78991542f0c0942ec34f8b2839a59`，AMD64。
- 实际 Ceph 16.2.15 Pacific / FileStore：从 OSD 的本地 type、OSD metadata、
  `ceph daemon osd.0 config get osd_objectstore` 和 daemon 日志交叉验证。
  不以 Monitor 配置库 `ceph config get` 返回的默认 bluestore 推断运行类型。
- Docker VM 为 ARM64、11 vCPU、25162145792 字节内存。Ceph 服务端跨架构运行，
  Omni 和两个 JuiceFS 客户端为原生 ARM64；容器没有统一 CPU/内存配额。
- 全部 OSD 使用同一 Docker VM / 宿主机磁盘，不是独立物理故障域。
- cache-size 0 只关闭 JuiceFS 块缓存；SKIP_DROP_CACHES=true，未清空 Linux、
  Ceph 或宿主机缓存。FileStore 与 Omni O_DIRECT 的缓存路径不同，不能称为冷盘读。
- Omni 保留全固定副本 durable ACK、数据/元数据屏障、SHA-256、墓碑及 ID 不复用；
  Ceph size=3 / min_size=2。健康时均测三副本，但故障时可用性语义不同。
- 宿主机存在其他用户应用和 6 个非测试容器，未擅自停止。开始时 load 5.56/5.97/5.92，
  已用 swap 约 7.22 GiB。交错三轮和中位数只能减轻噪声，不能证明统计显著性。
- Stat / FUSE / Update meta 涉及 JuiceFS、Redis 和调度，不是纯 ChunkServer 延迟。
- Put / Get / Delete 是整次 bench 的直方图差分均值，不是独立固定大小压测，
  Delete 还可能受异步清理和采样时机影响；必须同时查看 operation 数量。

## 六轮原始结果与汇总

六轮已全部完成，外层批处理退出码 0；逐轮核实 success marker、all suites passed
和临时项目清理。结果取各自三次样本的中位数，不是挑选最好样本。

| 项目 | Omni 中位数 | RADOS 中位数 | 本环境观察 |
| --- | ---: | ---: | --- |
| 大文件写入 | 389.47 MiB/s | 307.68 MiB/s | Omni 吞吐 1.27× |
| 大文件读取 | 1411.60 MiB/s | 2206.47 MiB/s | RADOS 吞吐 1.56× |
| 小文件写入 | 381.40 files/s | 550.70 files/s | RADOS 吞吐 1.44× |
| 小文件读取 | 1764.80 files/s | 2950.10 files/s | RADOS 吞吐 1.67× |
| Stat | 17114.60 files/s | 28218.50 files/s | RADOS 吞吐 1.65× |
| FUSE 操作延迟 | 0.71 ms/op | 0.53 ms/op | Omni 延迟高 34.0% |
| 元数据更新延迟 | 0.65 ms/op | 0.48 ms/op | Omni 延迟高 35.4% |
| Put Object | 18.78 ms/op | 18.64 ms/op | Omni 延迟高 0.8% |
| Get Object | 2.66 ms/op | 2.51 ms/op | Omni 延迟高 6.0% |
| Delete Object | 1.63 ms/op | 2.48 ms/op | Omni 延迟低 34.3%，计数不全相等，见下文 |
| Cache 写入 | — | — | 未测（0 operations） |
| Cache 读取 | — | — | 未测（0 operations） |

大文件写入中位数 Omni 高 26.6%；大文件读取、小文件读取 RADOS 分别为
Omni 的 1.56×、1.67×，因此尚未达到全面超过 RADOS 的目标。Put/Get 差距较小，
分别约 0.8% / 6.0%，不足以在当前噪声下声称显著优劣。

### 全部运行 ID

1. Omni：`20261009-141352-97872`，[`test-suite.log`](../tests/results/20261009-141352-97872/test-suite.log)。
2. RADOS：`20261009-141531-99239`，[`test-suite.log`](../tests/results/20261009-141531-99239/test-suite.log)。
3. RADOS：`20261009-141632-99829`，[`test-suite.log`](../tests/results/20261009-141632-99829/test-suite.log)。
4. Omni：`20261009-141728-510`，[`test-suite.log`](../tests/results/20261009-141728-510/test-suite.log)。
5. Omni：`20261009-141906-2032`，[`test-suite.log`](../tests/results/20261009-141906-2032/test-suite.log)。
6. RADOS：`20261009-142037-3552`，[`test-suite.log`](../tests/results/20261009-142037-3552/test-suite.log)。

| 项目 | Omni 1 | RADOS 1 | RADOS 2 | Omni 2 | Omni 3 | RADOS 3 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 大文件写入（MiB/s） | 297.05 | 307.68 | 263.53 | 389.47 | 397.12 | 326.14 |
| 大文件读取（MiB/s） | 1299.67 | 2206.47 | 1991.61 | 1411.6 | 1775.52 | 2543.91 |
| 小文件写入（files/s） | 381.4 | 550.7 | 463.9 | 333 | 503.6 | 583.5 |
| 小文件读取（files/s） | 1293.7 | 1883.6 | 2950.1 | 1764.8 | 2206.1 | 3326 |
| Stat（files/s） | 14778.9 | 28218.5 | 29622.7 | 17114.6 | 19330 | 26385.4 |
| FUSE 操作延迟（ms/op） | 0.72 | 0.53 | 0.62 | 0.71 | 0.52 | 0.47 |
| 元数据更新延迟（ms/op） | 0.65 | 0.48 | 0.54 | 0.67 | 0.47 | 0.45 |
| Put Object（ms/op） | 21.21 | 18.64 | 21.68 | 18.78 | 15.95 | 18.43 |
| Get Object（ms/op） | 3.56 | 2.51 | 2.78 | 2.66 | 1.96 | 2.22 |
| Delete Object（ms/op） | 1.7 | 2.48 | 2.93 | 1.63 | 1.11 | 2.43 |
| Cache 写入（operations） | 0 | 0 | 0 | 0 | 0 | 0 |
| Cache 读取（operations） | 0 | 0 | 0 | 0 | 0 | 0 |

| 计数 / 资源 | Omni 1 | RADOS 1 | RADOS 2 | Omni 2 | Omni 3 | RADOS 3 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| FUSE 操作延迟 operations | 80903 | 80098 | 80625 | 80921 | 80646 | 80452 |
| 元数据更新延迟 operations | 16044 | 16043 | 16043 | 16043 | 16043 | 16043 |
| Put Object operations | 4256 | 4256 | 4256 | 4256 | 4256 | 4256 |
| Get Object operations | 4260 | 4260 | 4260 | 4260 | 4260 | 4260 |
| Delete Object operations | 4256 | 4256 | 4253 | 4256 | 4256 | 4256 |
| bench 秒数（不含建群） | 23.1 | 16.5 | 18.3 | 22.8 | 16.7 | 14.8 |
| JuiceFS CPU %（bench 输出，非集群 CPU） | 70.3 | 75.4 | 63.1 | 66.1 | 69.6 | 68.3 |
| JuiceFS memory MiB（非集群 RSS / 峰值） | 144.3 | 815.3 | 800.8 | 145.5 | 139.7 | 758.6 |

RADOS 2 的 Delete 为 4253，而其他轮为 4256，不掩盖 3 次差异。bench 通过只表示
正常结束，不能用它宣称删除完全等价或无数据问题；异步 GC / 采样窗口影响必须
另外验证。表中 Delete 中位数只作观察，不作为独立删除协议性能胜出的证明。
Cache 两项 0 operations，不以 0.00 ms/op 声称获得缓存性能成绩。

### 波动范围

| 项目 | Omni 最小—最大 | RADOS 最小—最大 |
| --- | ---: | ---: |
| 大文件写入（MiB/s） | 297.05—397.12 | 263.53—326.14 |
| 大文件读取（MiB/s） | 1299.67—1775.52 | 1991.61—2543.91 |
| 小文件写入（files/s） | 333—503.6 | 463.9—583.5 |
| 小文件读取（files/s） | 1293.7—2206.1 | 1883.6—3326 |
| Stat（files/s） | 14778.9—19330 | 26385.4—29622.7 |
| FUSE 操作延迟（ms/op） | 0.52—0.72 | 0.47—0.62 |
| 元数据更新延迟（ms/op） | 0.47—0.67 | 0.45—0.54 |
| Put Object（ms/op） | 15.95—21.21 | 18.43—21.68 |
| Get Object（ms/op） | 1.96—3.56 | 2.22—2.78 |
| Delete Object（ms/op） | 1.11—1.7 | 2.43—2.93 |

Omni 三轮大写、大读、小读逐轮改善，但期间代码没有变化；RADOS 小读也从
1883.6 到 3326.0 files/s。环境、缓存和运行顺序可能影响结果，未隔离这些因素，
不能把变化当作新的代码优化收益。三样本中位数不是统计置信区间。

## 收尾

- 六个临时测试项目的容器、数据卷、网络已清理；未删除用户现有集群或数据。
- 未拉镜像 / 重建镜像；Docker 镜像仍为 33 个、BuildKit 缓存仍为 3.338 GB。
- 最后宿主机约 100 GiB 可用；共享卷 79.48 GB 与开始的 79.43 GB 基本一致。
- 最终核实 ChunkServer 与 JuiceFS 适配层 SHA-256 均未变化。
- 本轮没有降低 durable ACK / Flush / checksum 语义，没有修改性能业务代码。
- 本轮是性能比较，不冒充新的故障恢复验证、全量 make unit 或 JuiceFS 集成测试。
