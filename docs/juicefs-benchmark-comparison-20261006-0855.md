# JuiceFS Immutable / RADOS 本轮复测（2026-10-06 08:55–09:03）

## 结论

同一版本、同一负载交替运行三组，共六次 bench，全部通过。
大文件写入接近 RADOS（中位数低约 3.1%）；其他吞吐/平均延迟指标仍落后。
不能用单轮 355.32 MiB/s 的大文件写入宣称稳定超越 RADOS。
本轮只做性能对比和记录，没有修改业务代码或持久化语义。

## 配置和边界

两侧均为 3 MON、3 OSD、Redis 元数据、1 个 JuiceFS 客户端，共 8 个运行容器。
初始化工具容器不计入 bench 阶段；前一套清理完成才启动下一套。
8 PG、3 副本、4 threads；每线程 256 MiB 大文件、1000 个 128 KiB 小文件。
bench block 1 MiB，format block 4 MiB，compression none，cache-size 0。
Omni 为 Immutable Pool（PutChunk / ReadChunk，不走 Multi-Raft），每 OSD
24 GiB 稀疏设备。复用已有镜像和依赖缓存，没有拉取或构建新镜像；
每轮仍使用当前源码构建 JuiceFS benchmark 二进制，创建全新数据卷和文件系统。

重要限制：

- 同一 Docker Desktop 宿主机，不是三台独立物理机；没有隔离用户原有后台服务。
- Omni 为 ARM64/SPDK io_uring；本轮容器中核实 Ceph 为 Pacific 16.2.15、
  x86_64/FileStore，在 ARM64 宿主机上运行。两侧 JuiceFS 客户端为 ARM64。
- 未清空系统页缓存，读取不是冷读；关闭 JuiceFS 块缓存不代表关闭系统页缓存。
- 拓扑和工作负载对齐不代表 CPU 架构、存储引擎、调度资源、故障可用性完全等价。
  不是现代 Ceph BlueStore 的最终产品性能结论。
- Stat/FUSE/Update meta 包含 JuiceFS 和 Redis，不能全部归因于存储后端。
- 表里的 ms/op 是 JuiceFS bench 的平均值，不是 P95/P99。
- Cache 读写都是 0 operations，未测试；不能把 0.00 ms 当成通过或优势。
- Delete 来自异步清理统计：Omni 4256/4256/4256，RADOS 4134/4256/4256，
  不作为严格同工作量的独立删除 benchmark。

## 三轮逐指标中位数

| 项目 | Immutable | RADOS | 比较 |
| --- | ---: | ---: | --- |
| 大文件写 MiB/s | 299.75 | 309.37 | RADOS 吞吐 1.03 倍 |
| 大文件读 MiB/s | 1167.24 | 2045.73 | RADOS 吞吐 1.75 倍 |
| 小文件写 files/s | 311.9 | 623.5 | RADOS 吞吐 2.00 倍 |
| 小文件读 files/s | 1551.2 | 2449.8 | RADOS 吞吐 1.58 倍 |
| Stat files/s | 15597.0 | 28214.7 | RADOS 吞吐 1.81 倍 |
| FUSE ms/op | 0.83 | 0.50 | Immutable 平均耗时 1.66 倍 |
| Update meta ms/op | 0.71 | 0.49 | Immutable 平均耗时 1.45 倍 |
| Put object ms/op | 23.19 | 18.50 | Immutable 平均耗时 1.25 倍 |
| Get object ms/op | 4.22 | 2.72 | Immutable 平均耗时 1.55 倍 |
| Delete object ms/op | 4.48 | 2.26 | 操作数不等，仅作诊断参考 |

每轮 Put 4256、Get 4260 operations。所有六个结果目录均包含
`juicefs-bench.success` 和 `[test] all suites passed`。
性能成功不替代数据正确性、断电恢复或完整集成测试。

## 原始结果

日志入口：`tests/results/<run-id>/test-suite.log`。
Omni 阶段采样：同目录下 `metrics-series/` 与 `performance-summary.txt`。

| 组别 | Immutable run-id | RADOS run-id |
| --- | --- | --- |
| 1 | 20261006-085536-94556 | 20261006-085719-95843 |
| 2 | 20261006-085819-96324 | 20261006-090001-97478 |
| 3 | 20261006-090049-97911 | 20261006-090223-99413 |

| 项目 | Immutable 三轮 | RADOS 三轮 |
| --- | --- | --- |
| 大文件写 MiB/s | 299.75 / 355.32 / 298.11 | 309.37 / 334.3 / 304.3 |
| 大文件读 MiB/s | 1137.29 / 1297.31 / 1167.24 | 1973.3 / 2115.68 / 2045.73 |
| 小文件写 files/s | 295.3 / 311.9 / 338.4 | 603.9 / 735.9 / 623.5 |
| 小文件读 files/s | 1714 / 1551.2 / 1304 | 2449.8 / 2993.8 / 1881.6 |
| Stat files/s | 15597 / 16592.3 / 10712.1 | 17368.7 / 29484.2 / 28214.7 |
| FUSE ms/op | 0.88 / 0.83 / 0.81 | 0.5 / 0.42 / 0.53 |
| Update meta ms/op | 0.71 / 0.72 / 0.67 | 0.49 / 0.48 / 0.49 |
| Put object ms/op | 24.33 / 20.75 / 23.19 | 18.5 / 16.15 / 18.62 |
| Get object ms/op | 4.26 / 3.85 / 4.22 | 2.72 / 2.53 / 2.98 |
| Delete object ms/op | 4.48 / 5.31 / 4.33 | 2.26 / 2.2 / 2.76 |

首轮 Immutable 的每副本阶段均值：数据 flush 3.73–3.90 ms，
PREPARED 状态 flush 2.15–2.37 ms，checksum 0.23–0.25 ms，
buffer_copy 0.033–0.039 ms。持久化等待值得优先调查，但这些阶段存在
副本并行与包含关系，不能相加成单请求耗时，也不能据此单独解释所有性能差距。

## 复现命令

```sh
OMNISTORE_TEST_BUILD=0 OMNISTORE_TEST_BUILD_IMAGES=0 \
OMNISTORE_PERF_OSD_DISK_SIZE=24G \
OMNISTORE_PERF_BIG_FILE_SIZE=256M \
OMNISTORE_PERF_SMALL_FILE_COUNT=1000 make performance

OMNISTORE_TEST_BUILD=0 OMNISTORE_TEST_BUILD_IMAGES=0 \
OMNISTORE_PERF_BIG_FILE_SIZE=256M \
OMNISTORE_PERF_SMALL_FILE_COUNT=1000 make performance-rados
```

跳过构建要求已存在与当前源码对应的 ChunkServer/Monitor/omnistorectl 二进制；
源码变化后必须先构建，不能把旧二进制结果当作新版本。

本轮 ChunkServer SHA-256 未变化：
`a241598fa822febc9909b3cabc755e6f3aab878085046feb5171ba8ce3a74d1c`。

按六个精确 Compose project 标签检查，没有遗留测试容器、数据卷或网络。
用户原有服务与共享缓存保留。最终宿主机剩余约 107 GiB；
Docker 卷回到 69 个 / 78.22 GB，BuildKit 3.338 GB，镜像 33 个 / 17.48 GB。

