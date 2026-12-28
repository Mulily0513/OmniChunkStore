# 原生 ARM64 / BlueStore 性能基线

2026-10-12 完成切换与首轮验证，2026-10-13 核对结果。

下文保留当时的参数和命令用于复盘。当前这个基准由
[JuiceFS 仓库](https://github.com/Mulily0513/juicefs/tree/omnistore-integration/tests/performance/omnistore)
维护，从该仓库运行 `make benchmark.rados`。当前基准的架构和 Ceph 版本以其 Compose 文件为准。

## 已实现

- RADOS 使用官方 Ceph Tentacle 20.2.4 原生 ARM64 镜像，固定 ARM64
  manifest 摘要：`sha256:6e6bc7b28fa1b334108a3646af5533dfb50db508efdf5b358eb7dd0dd37a48aa`。
  不再使用 AMD64 仿真的旧 Ceph demo / FileStore。
- 压测客户端也基于同一 Ceph 镜像，使用匹配的 librados / 开发头文件
  20.2.4、Go 1.25.10。保留正常的运行时 JuiceFS 源码构建入口。
- 三个独立 MON 容器、三个独立 BlueStore OSD 容器、一个 Redis 容器和
  一个 JuiceFS 客户端：常规运行共八个容器。bootstrap / 客户端预检是
  一次性任务，不是额外常驻服务；没有额外 Ceph MGR 容器。
- 8 PG、size=3、min_size=3，关闭 PG 自动调整与压缩。保留 Ceph 原生
  持久化路径及 CRC32c 校验；OmniStore 保留全对象 SHA256、全部必需副本
  durable ACK、真实 flush 和墓碑语义，未修改产品数据路径。
- 每轮使用全新 Compose project / 私有卷，结束后只清理该轮资源。
  旧 FileStore 卷不会被原地格式化，也不会复用为 BlueStore。

相关实现：

- `tests/infrastructure/performance/compose/rados-cluster.yml`
- `tests/infrastructure/performance/compose/rados-performance-services.yml`
- `tests/infrastructure/performance/dockerfiles/juicefs-rados-performance-test.Dockerfile`
- `tests/infrastructure/performance/scripts/ceph-node.sh`
- `tests/performance/rados/cluster.sh`

## 资源与缓存

两边性能 Compose 使用同名环境变量设置相同的每角色上限；普通 deploy
和 integration 的资源配置不受影响。

| 角色 | 容器数量 | 每容器 CPU quota | 每容器内存上限 |
| --- | ---: | ---: | ---: |
| Monitor / MON | 3 | 1 CPU | 1 GiB |
| OSD | 3 | 2 CPU | 3 GiB |
| Redis | 1 | 1 CPU | 512 MiB |
| JuiceFS 客户端 | 1 | 2 CPU | 2 GiB |

对应变量为 `OMNISTORE_PERF_{MON,OSD,REDIS,CLIENT}_CPUS` 和
`OMNISTORE_PERF_{MON,OSD,REDIS,CLIENT}_MEMORY_LIMIT`。
这是 CPU 配额，不是独占物理核心；OmniStore 自身的 Reactor 绑核仍保留。

JuiceFS block cache=0，两边都关闭 writeback / prefetch。OmniStore OCF
数据缓存关闭；Ceph 关闭默认 buffered read / write，BlueStore cache
预算 512 MiB，全部分给元数据 / RocksDB / onode（0.50 / 0.46 / 0.04），
OSD memory target 为 2048 MiB。Ceph 元数据缓存不可与 OCF 数据缓存混为
一谈；两种实现的内部内存布局不同，统一的是容器总预算和数据缓存策略。

Ceph cache 和 memory target 可分别通过 `OMNISTORE_RADOS_CACHE_MB`、
`OMNISTORE_RADOS_OSD_MEMORY_TARGET_MB` 设置；实际值会被预检读取并校验。

## 验证门禁

开始 bench 前读取实际镜像架构、容器 CPU / 内存配置、MON quorum、
CRUSH host 数、Pool PG / 副本参数、三个 OSD 的 `type`、backing block
文件及 admin socket 中的 cache / checksum / objectstore 配置。
同时验证客户端是 ARM64、librados 20.2.4，保存到结果目录的
`rados-baseline/`。检查不满足时退出，不依赖调用方开启 `set -e`。

已验证负向场景：调用方处于 `set +e`，输入 size=2 / min_size=2 的
Pool fixture 时，门禁返回失败而不是继续 benchmark。

初次切换暴露并处理了三项测试基础设施问题：

1. 旧 Debian 客户端链接 librados 16，无法连接新认证配置。升级客户端
   到匹配的 librados 20.2.4，没有关闭认证或启用旧密码套件来绕过。
2. 新版 Pool JSON 字段是 `pg_placement_num`；校验字段已修正，检查失败
   现在显式返回错误，避免被日志包装函数的 `set +e` 掩盖。
3. 本次新增的 cache 比例漏算了独立 onode 预算，导致 mkfs 拒绝启动。
   已修正三部分合计为 1.0，并增加已退出 OSD 的快速失败检查。

新版客户端认证机制参见
[Ceph 官方 CephX 配置说明](https://docs.ceph.com/en/tentacle/rados/configuration/auth-config-ref/)。

## 首轮官方 JuiceFS bench

两轮从源码构建、format、mount、官方 bench、成功标记和限定项目清理均
通过。它们是新配置下的第一组样本，不是统计显著的最终性能结论。

| 项目 | OmniStore Immutable | ARM64 Ceph 20.2.4 BlueStore |
| --- | ---: | ---: |
| 大文件写 MiB/s | 419.73 | 468.39 |
| 大文件读 MiB/s | 1348.00 | 1107.66 |
| 小文件写 files/s | 320.1 | 315.4 |
| 小文件读 files/s | 423.2 | 512.5 |
| Stat files/s | 1971.7 | 1992.0 |
| FUSE ms/op | 1.04 | 0.96 |
| Metadata ms/op | 1.02 | 1.25 |
| Put Object ms/op | 24.99 | 21.89 |
| Get Object ms/op | 6.07 | 3.44 |
| Delete Object ms/op | 2.18 | 1.50 |
| Cache 写 / 读次数 | 0 / 0 | 0 / 0 |

完整日志：

- RADOS：`tests/results/20261012-143729-35839/test-suite.log`
  （bench 41.1 秒，不含集群初始化和首次编译）。
- Omni：`tests/results/20261012-144142-36915/test-suite.log`
  （bench 40.1 秒，不含集群初始化和编译）。
- 两轮都生成 `juicefs-bench.success`，runner 正常退出。之后核对只有原来
  六个用户容器运行，无这两轮私有卷遗留，宿主空闲约 85 GiB。

工作量：4 workers，每线程 512 MiB 大文件、1000 个 128 KiB 小文件，
bench block=1 MiB、format block=4 MiB。RADOS JuiceFS SHA256 为
`b8f9d6f1a53780f01b0e28a81d9a7d63c4d61b71a72c4a2a352e9e81468f28f1`；
Omni JuiceFS 为 `55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`；
ChunkServer 为 `6a82fed10efca2e91c4aba474f4eae2f36c1d0314f818972655ead212220fedb`。

复现参数（替换末尾 target 可运行 OmniStore）：

```sh
OMNISTORE_PERF_OSD_DISK_SIZE=24G \
OMNISTORE_PERF_THREADS=4 \
OMNISTORE_PERF_BIG_FILE_SIZE=512M \
OMNISTORE_PERF_SMALL_FILE_SIZE=128K \
OMNISTORE_PERF_SMALL_FILE_COUNT=1000 \
OMNISTORE_PERF_CACHE_SIZE=0 \
make performance-rados
# 同样参数：make performance
```

## 结论边界

当前仍是同一 Docker Desktop VM 上的容器测试。BlueStore 使用每轮私有
Named Volume 中的 24 GiB 稀疏 regular backing file，不接触宿主物理盘，
与 OmniStore 文件后端共享 Docker 磁盘环境；这不是三台独立服务器上的
裸 NVMe 部署。默认小负载为 64 MiB / 100 小文件，不能与上表混用。

未清除 Linux / 宿主页面缓存，不是严格冷缓存测试。两边客户端的发行版、
后端校验算法、线程模型、内部元数据缓存及观测采样开销仍有区别。
文件 Stat / FUSE / Metadata 涉及 JuiceFS、Redis、内核和调度，不可把
差异全部归因于对象存储；Put/Get 是混合对象操作统计，不是独立微基准。
旧 FileStore / AMD64 结果继续保留为历史，不能并入本表或作为现代 Ceph
结论。全面超过 RADOS 的目标尚未达成。
