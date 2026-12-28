# OmniStore 测试体系

OmniStore 的测试按测试性质分为四类：

```text
Unit          单元测试
Integration   集成测试
Robustness    故障恢复与数据正确性测试
Performance   性能测试
```

所有跨进程测试默认在 Docker 中执行，并使用 `deploy/docker/compose/runtime.yml`
启动真实的 OmniStore Monitor/OSD 集群。测试基础设施可以叠加 JuiceFS、E2E 和
性能测试服务，但 Deploy 本身不依赖测试目录。

## 目录结构

```text
tests/
├── Makefile
├── CMakeLists.txt
├── lib/
│   ├── orchestrate.sh             # 公共 Docker 测试编排入口
│   ├── compose.sh                 # Compose 项目和覆盖文件
│   ├── cluster.sh                 # 集群启动和 OSD 启动顺序
│   ├── readiness.sh               # Monitor、OSD、Redis、PG 就绪检查
│   ├── cluster-control.sh                   # noout、Pool、PG 和容量检查
│   └── diagnostics.sh             # 日志、磁盘检查和清理
├── integration/
│   ├── omnistore/
│   │   ├── run.sh              # OmniStore 集成测试入口
│   │   ├── execute.sh          # OmniStore 集成测试执行器
│   │   ├── cluster/
│   │   ├── sdk/
│   │   ├── localstore/
│   │   └── config/
│   └── juicefs/
│       ├── run.sh              # JuiceFS 集成测试入口
│       └── execute.sh          # JuiceFS 集成测试执行器
├── performance/
│   ├── juicefs/
│   │   ├── run.sh              # OmniStore 后端性能测试入口
│   │   └── execute.sh          # JuiceFS benchmark 执行器
│   └── rados/
│       ├── run.sh              # RADOS 后端性能测试入口
│       └── cluster.sh          # Ceph/Redis 测试集群生命周期
├── robustness/
│   ├── mutable/                # Mutable 流量、模型和验证
│   ├── immutable/              # Immutable 流量、模型和验证
│   ├── history/                # 共用持久化操作历史
│   ├── traffic/                # 共用执行器和流量调度
│   ├── fault/                  # 共用故障注入
│   ├── report/
│   ├── run.sh                  # 选择类型或顺序运行两种
│   └── execute.sh              # 故障场景生命周期
├── infrastructure/
│   ├── common/
│   │   ├── compose/
│   │   │   ├── build-cache.yml
│   │   │   ├── juicefs-runtime.yml
│   │   │   └── omnistore-test-cluster.yml
│   │   └── config/omnistore-test-cluster/
│   ├── integration/
│   │   ├── compose/juicefs-integration-services.yml
│   │   └── dockerfiles/juicefs-integration-test.Dockerfile
│   └── performance/
│       ├── compose/
│       │   ├── juicefs-performance-services.yml
│       │   ├── rados-cluster.yml
│       │   └── rados-performance-services.yml
│       └── dockerfiles/
│           ├── juicefs-performance-test.Dockerfile
│           └── juicefs-rados-performance-test.Dockerfile
└── results/
```

纯单元测试继续放在实现代码附近，例如 `src/chunkserver/tests/`、Monitor 的 Go
包测试和 `sdk/go` 的 Go 测试；`tests/` 主要保存需要跨进程或真实集群的
测试。

## Make 入口

```bash
make unit
make integration
make robustness
make performance
```

默认 `SUITE=all`，可用下表中的名称单跑。全量运行按顺序执行可独立运行的套件，汇总失败并返回非零；缺少 Docker、KVM 等依赖时不会跳过相关套件。

| 入口 | `SUITE` 可选值 | 默认覆盖 |
| --- | --- | --- |
| `unit` | `protocol`、`go`、`runtime`、`transport`、`localstore`、`pg`、`service` | 协议与模块边界检查、C++ 和 Go 单测 |
| `integration` | `omnistore`、`node-launcher`、`localstore-spdk`、`juicefs`、`juicefs-extended` | 所列全部套件，含 JuiceFS 两套后端 |
| `robustness` | `mutable`、`immutable` | 两个池的故障恢复，各用独立测试集群 |
| `performance` | `immutable` | 原生 Immutable SDK 压测；默认启动 TCP + SPDK `io_uring` 集群 |

默认 [GitHub Actions](../.github/workflows/ci.yml) 只运行两类测试：Protocol Check 与 C++／Monitor／CLI／SDK 单元测试，以及 JuiceFS FUSE 与 S3 Gateway 端到端测试。单测与端到端测试共用一次 OmniChunkStore 构建；JuiceFS 固定为 `25de0a8cde8fdd133827c7ee43cd57699694e01d`，链接当前 checkout 的 SDK 和原生 RDMA 库。

两项端到端测试共用一个 QEMU/KVM 来宾中的三 OSD 集群。控制面使用 TCP/gRPC，数据面强制 Soft-RoCE（`rdma_rxe`），每个 OSD 通过 SPDK/VFIO 独占一块仿真 PCIe NVMe。唯一的 Pool 是 Immutable，写入要求三个副本都持久化；不回退到 TCP 数据面、Mutable、io_uring 或 AIO。FUSE 与 Gateway 使用不同的 Redis DB，并由 SDK 为两者分配互不复用的物理 ChunkID，并验证重挂载／重启后的逐字节读回。这是功能验证，不是物理 RDMA/NVMe 性能测试。

富客户端升级的 WSL 复验使用 SDK `d4d7cb49` 和 JuiceFS `bd3b4a6b`。
`make integration SUITE=juicefs JUICEFS_BACKEND=rdma-nvme` 使用预构建 payload 正常退出，
来宾控制台同时出现 FUSE、Gateway 和全局通过标记。该 payload 复用了 `e9c05b28`
的 ChunkServer、Monitor、CLI 二进制，两次提交间这三个组件的生产源码未变。
来宾日志与构建版本保存在 WSL 实验目录 `jfs-verified-launcher.Wc5kqn`；不是 GitHub Actions 结果。

后续在 WSL 从 `1ba4591d` 的 SDK 重建 JuiceFS `bd3b4a6b`，复用宽条带 EC
验证的 ChunkServer、RDMA native、Monitor 和 CLI 二进制。使用独立 QEMU/KVM
来宾和同样的三块仿真 NVMe，运行仓库的 guest 脚本；FUSE、Gateway 和全局
通过标记均出现，来宾正常退出。此轮不包含随后提出的 RDMA receive-repost 修改。
版本、二进制摘要和来宾输出位于 WSL 实验目录 `jfs-current-qemu.zvCoAz`。

`48ad34ce` 的 SDK、ChunkServer 和 RDMA native 库也在同一配置的全新来宾通过了
FUSE、Gateway 和全局检查，来宾退出码为 0；Monitor/CLI 源码未变，继续复用。
版本、摘要和来宾日志位于 `jfs-rdma-repost.gYSntp`。这仍是仿真 NVMe 验证，不是
物理硬件或 GitHub Actions 结果。

固定的 JuiceFS 版本使用数值 ChunkID 和 BlockMap v2；本地可用 `JUICEFS_COMMIT` 指定其他兼容提交。

本地 Docker 集成、扩展测试、故障恢复和性能测试仍可手动执行：

```bash
make unit SUITE=localstore
make integration SUITE=omnistore
make integration SUITE=juicefs JUICEFS_BACKEND=tcp-uring
make integration SUITE=juicefs-extended
make robustness SUITE=immutable
make performance SUITE=jfs-rados
```

故障恢复的契约与参数见 [robustness/README.md](robustness/README.md)。

`make integration SUITE=juicefs` 默认使用 JuiceFS 提交 `25de0a8cde8fdd133827c7ee43cd57699694e01d`，
使用当前 OmniChunkStore checkout 的 `sdk/go`（`go.mod` 的本地替换），不会下载另一版 SDK。
如果 `../juicefs` 不存在，会拉取固定提交；已有 checkout 不符合时直接失败，不自动切换或覆盖。
`make integration SUITE=juicefs-extended` 使用 TCP + SPDK io_uring 跑分层测试、Compact、WebDAV 和 ioctl，可用 `JUICEFS_REPOSITORY`、`JUICEFS_REF` 指定手动版本。

`make integration SUITE=juicefs` 默认 `JUICEFS_BACKEND=both`，依次运行 TCP + SPDK io_uring 和 Soft-RoCE + SPDK NVMe，两套都覆盖 FUSE 和 Gateway。CI 用同一入口指定 `JUICEFS_BACKEND=tcp-uring` 或 `JUICEFS_BACKEND=rdma-nvme`，不运行其他集成套件。NVMe 路径需要 KVM、QEMU、cloud-localds、genisoimage 和 AWS CLI v2；CI 可以通过 `JUICEFS_NVME_WORK_DIR` 传入预构建的 payload 目录的父目录。

Docker 的 `JUICEFS_BACKEND=tcp-uring` 路径中，两项 E2E 共用一个 TCP + SPDK `io_uring` 测试集群、同一个固定三副本 Immutable Pool，
分别使用 Redis DB 1、2，由 SDK 分配互不复用的物理 ChunkID。FUSE 实际挂载并在卸载重挂后逐字节比对；
两项测试均确认使用 BlockMap v2。Gateway 通过 S3 客户端写入、重启后做 HEAD/List/下载比对、跨 4 MiB 边界的 Range GET 和删除。不允许回退到 Mutable 或 AIO。
默认 Docker seccomp 会拦截 `io_uring`，导致 OSD 在 mkfs 阶段退出，Monitor 只能返回 `noOsdsExist`。
测试入口从固定且校验过的 Moby 默认 profile 放行三个 `io_uring` 系统调用，只应用到执行存储测试的临时容器。
运行主机需要 `curl`、`jq`、`shasum`、`/dev/fuse`，并且 Linux 内核允许 `io_uring`。

## 独立 LogStore 测试

在已安装项目依赖的 SPDK 开发环境中执行。测试只链接 LocalStore 及其依赖，使用独立的文件作为 bdev。

```bash
cmake --build build --target logstore_test
scratch=$(mktemp -d)
truncate -s 256M "$scratch/log.img"
cat > "$scratch/spdk.json" <<JSON
{"subsystems":[{"subsystem":"bdev","config":[
  {"method":"bdev_uring_create","params":{"name":"LogTest","filename":"$scratch/log.img","block_size":512}},
  {"method":"bdev_error_create","params":{"base_name":"LogTest"}}
]}]}
JSON
run_logstore_test() {
  build/tests/logstore_test --no-huge -s 2048 -m '[0]' --json "$scratch/spdk.json"
}
run_logstore_test
crash_status=0
LOGSTORE_TEST_PHASE=crash run_logstore_test || crash_status=$?
if [ "$crash_status" -eq 42 ]; then
  LOGSTORE_TEST_PHASE=recover run_logstore_test
else
  echo "Unexpected crash fixture status: $crash_status" >&2
  false
fi
```

将 `[0]` 换成当前进程允许运行的一个 CPU。测试会格式化 `EE_LogTest`，请使用专门为测试创建的镜像。

## 测试基础设施

`tests/lib/orchestrate.sh` 负责：

1. 组合 Deploy 基础 Compose 和测试 Compose 扩展；
2. 创建带时间戳的临时 Compose project；
3. 启动三个 Monitor 和三个 OSD；
4. 创建测试池并等待 PG 进入 active 状态；
5. 调用对应测试目录中的执行脚本；
6. 收集日志和状态；
7. 只清理本轮创建的容器、网络和数据卷。

公共测试基础设施位于：

```text
tests/infrastructure/common/
├── compose/
│   ├── build-cache.yml       # 构建和依赖缓存
│   ├── juicefs-runtime.yml   # Redis 元数据服务
│   └── omnistore-test-cluster.yml # Monitor、OSD 和网络覆盖
└── config/omnistore-test-cluster/ # 测试集群配置
```

集成测试专属基础设施位于：

```text
tests/infrastructure/integration/
├── compose/juicefs-integration-services.yml
└── dockerfiles/juicefs-integration-test.Dockerfile
```

性能测试专属基础设施位于：

```text
tests/infrastructure/performance/
├── compose/
│   ├── juicefs-performance-services.yml
│   ├── rados-cluster.yml
│   └── rados-performance-services.yml
└── dockerfiles/
    ├── juicefs-performance-test.Dockerfile
    └── juicefs-rados-performance-test.Dockerfile
```

每个测试类别只加载自己的 Compose 和 Dockerfile；公共集群和 JuiceFS Redis
运行时由 `common/` 提供。这些镜像只提供测试运行环境，不属于 OmniStore 基础部署镜像。

具体测试入口先设置场景参数，再调用 `tests/lib/orchestrate.sh`。编排器完成集群
启动、就绪检查和 Pool/PG 初始化后，调用同目录下的 `execute.sh` 执行实际测试。
这样“测试选择”和“测试环境生命周期”不会混在一起。

## 性能测试

### 直接测量 Immutable Chunk

在专用集群中先创建目标 Immutable Pool，确认 PG 全部就绪。针对不同副本或 EC
策略重复以下命令；测试会写入数据并在结束时删除自己创建的 Chunk：

```sh
cd tests/integration/omnistore/sdk/go
OMNISTORE_E2E_MONITORS=127.0.0.1:3333 OMNISTORE_E2E_DATA_TRANSPORT=tcp \
OMNISTORE_IMMUTABLE_PERF=1 OMNISTORE_IMMUTABLE_PERF_POOL_ID=1 \
OMNISTORE_IMMUTABLE_PERF_CONCURRENCY=1,8 OMNISTORE_IMMUTABLE_PERF_DATASET_MIB=256 \
OMNISTORE_IMMUTABLE_PERF_OPS=128 OMNISTORE_IMMUTABLE_PERF_BATCH_OPS=128 \
go test -mod=readonly -count=1 -tags integration -v \
  -run '^TestImmutablePerformanceMatrix$/^(read-4MiB|write-4MiB)'
```

物理 RDMA + SPDK NVMe 环境需由测试集群直接提供相应硬件，SDK 在 Linux 以
`CGO_ENABLED=1` 编译并加载对应的 `libomnistore_rdma_native.so`，编译标签增加
`omnistore_rdma`，并强制 `OMNISTORE_E2E_DATA_TRANSPORT=rdma`。不要把 `auto`
在故障时回退后的结果记为 RDMA。对照 Backup Read 时固定其他参数，使用
`OMNISTORE_IMMUTABLE_PERF_HEDGE_INFLIGHT` 和 `OMNISTORE_IMMUTABLE_PERF_HEDGE_DELAY`；
预算 0 禁用 Backup Read，正预算且延迟 0 使用动态阈值。两组均可设置
`OMNISTORE_IMMUTABLE_PERF_HEDGE_METRICS=1`，输出每个读子测试在预热之后的
备读发出数和胜出数。开启备读时，跨采样批次的迟到请求可能影响 bdev 字节差值，
因此该差值是采样窗口内的磁盘读放大，不是每个 RPC 的精确归因。可选的
`OMNISTORE_IMMUTABLE_PERF_OSD_PIDS` 仅在同一 PID 命名空间统计 OSD CPU 时间。
P99.9 至少需要每个子测试 10,000 个有效样本；短跑只用于检查矩阵和量级。

多 PG 读取对比时，将 `OMNISTORE_IMMUTABLE_PERF_UNIFORM_PGS` 设为目标池的 PG 数
（至少 2），并确认所有 PG 已就绪。数据集的 4 MiB Chunk 数必须能被 PG 数整除。
准备阶段用 Native Write Intent 返回的实际 PG ID 分桶，只保留每个 PG 相同数量的
Chunk，并打印 PG ID 及每 PG 的 Chunk 数；无法构造均衡数据集则失败。
顺序读在各 PG 之间轮转，随机读在均衡样本中等概率选 Chunk；热点读仍只用一个
Chunk。做长尾对比可用 `OPS=10000`、`BATCH_OPS=200`（均带
`OMNISTORE_IMMUTABLE_PERF_` 前缀），用 `-run` 只选择读子测试，避免把长样本数
同时应用到写入负载。

显式 TCP 且关闭 Backup Read 时，可追加 `OMNISTORE_IMMUTABLE_PERF_TCP_WIRE=1`。
它使用 `omnistore_sdk_tcp_wire_bytes_total` 的前后差值，记录实际进出 SDK TCP
socket 的数据 RPC 帧字节数（包含 Protobuf、帧头及已发生的部分 I/O）。读统计
`native_read`，写统计 `native_put`（包括 PREPARE/COMMIT），不计删数据的清理、
其他控制 RPC、SDK 之外的后台修复、TCP/IP 头或重传；不是网卡流量或磁盘放大。
逻辑分母为成功操作数乘以单次逻辑字节数。指标启用会产生观测开销，应与默认
未启用指标的吞吐结果分开看。

WSL 三副本 3/3、TCP + SPDK io_uring 短跑（`tcp-wire.qPikfx/run.log`），每项
128 次、并发 1，按（请求帧 + 响应帧）除以逻辑字节数：

| 操作 | 逻辑字节 | TCP 请求帧字节 | TCP 响应帧字节 | 帧放大 |
| --- | ---: | ---: | ---: | ---: |
| 4 KiB 随机读 | 524288 | 12354 | 528768 | 1.03211× |
| 4 MiB 顺序读 | 536870912 | 12032 | 536875648 | 1.00003× |
| 4 MiB Write Once | 536870912 | 1610846574 | 12288 | 3.00053× |

在同一测试主机上，可用 `OMNISTORE_IMMUTABLE_PERF_SPDK_SOCKETS` 指定各独占测试
OSD 的 `osd.sock`（逗号分隔，每个 OSD 只有一个 bdev）。测试在每批实际负载
起止处读取 SPDK `bdev_get_iostat`，累加各 bdev 字节差值，除以逻辑字节量。
快照和写后清理不计入负载耗时，也不把清理计入 bdev 字节。结果包含快照区间内的
所有 bdev I/O（含元数据及同期后台流量），不代表底层文件系统、虚拟磁盘宿主或
SSD 内部 NAND 读写量。必须使用独占集群，不要混跑其他负载。

WSL 三副本 3/3、TCP + SPDK io_uring（`spdk-bdev.zEHWwg/run.log`），每项
128 次、并发 1，SPDK bdev 层结果如下。4 KiB 读需要覆盖完整的 32 KiB CRC 验证块。

| 操作 | bdev 读字节 | bdev 写字节 | bdev 读／写放大 |
| --- | ---: | ---: | ---: |
| 4 KiB 随机读 | 4194304 | 0 | 8.00000× ／ 0 |
| 4 MiB 顺序读 | 536870912 | 0 | 1.00000× ／ 0 |
| 4 MiB Write Once | 1880064 | 1614065664 | 0.00350× ／ 3.00643× |

同配置的 4 KiB 随机读另以 16 MiB 种子集、1 秒预热、每个并发档 12,000
次测量（`tail-tcp.nOI0Vd/run.log`）。两档 bdev 读放大均为 8×；这是同机热
数据集的尾部采样，不是冷盘或生产网络延迟，也不覆盖其他负载的 P99.9。

| 并发 | IOPS | P50 | P95 | P99 | P99.9 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1871.5 | 0.473 ms | 0.977 ms | 1.626 ms | 2.521 ms |
| 8 | 14341.7 | 0.486 ms | 0.893 ms | 1.501 ms | 3.031 ms |

显式 RDMA 可以用 `OMNISTORE_IMMUTABLE_PERF_RDMA_PORT=/sys/class/infiniband/<device>/ports/<port>`
记录 Linux RDMA 端口计数差值。优先读取 `port_xmit_data` / `port_rcv_data`（4 字节
为单位，报告时换算成字节）；若二者均不存在，只在 `sent_pkts` / `rcvd_pkts` 均存在
时报告包数。采样排除预热和写后清理，但统计整个端口，必须使用专用测试端口；
同机部署的发送与接收可能计到同一批报文，不可相加作为链路流量。

WSL 三副本 3/3、强制 Soft-RoCE + file-backed SPDK io_uring 的矩阵通过了并发
1、8 下的全部负载（`perf-rxe.5tyZnx/run.log`，每例 128 次）。RXE 没有字节计数，
以下发送与接收包数分别记录，不估算带宽。吞吐是逻辑吞吐，不是物理网卡或 NVMe 带宽。

| 操作（并发 1） | 逻辑 MiB/s | RXE TX / RX 包 | SPDK bdev 放大 |
| --- | ---: | ---: | ---: |
| 4 KiB 随机读 | 5.4 | 1536 / 1536 | 读 8.00000× |
| 4 MiB 顺序读 | 659.6 | 525184 / 525184 | 读 1.00000× |
| 4 MiB Write Once | 289.5 | 1575552 / 1575552 | 写 3.00643× |

`OMNISTORE_IMMUTABLE_PERF_MEMORY=1` 对每批活跃窗口记录 SDK 测试进程的 Go
`Mallocs`、`TotalAlloc` 差值和批次边界最大采样 RSS。Go 分配不含 native 分配，
不计预先创建的工作缓冲区、种子集和清理；RSS 包含进程驻留的 native 内存，
是采样值而非持续峰值，也不含 OSD 内存。
`OMNISTORE_IMMUTABLE_PERF_PAGE_LEASE=1` 将读取切到 `ReadPageLease`，报告实际
native-backed／fallback lease 数及槽位不可用次数，读完立即释放。默认 `ReadAt`
表示调用方自带缓冲区的路径。这两种模式的计数不能直接视为端到端零拷贝率：
native-backed 只说明 SDK 交付了 native buffer，不能排除传输或服务端的其他复制。
强制 RDMA 时，压测并发必须不超过 SDK 报告的 `SharedReadLeaseSlots`；高并发对照
可以给两种模式设置同一个 `OMNISTORE_IMMUTABLE_PERF_NATIVE_PAYLOAD_SLOTS`，
不通过重试掩盖 SDK 背压。

WSL Soft-RoCE + file-backed SPDK io_uring，3/3、16 MiB 热种子集、4 MiB
顺序读、并发 1：每种模式 10,000 个有效样本（`rxe-lease-tail.u4FDRr/run.log`）。

| SDK 读取方式 | 逻辑 MiB/s | P99.9 | Go allocs/op | Go B/op | SDK 采样 RSS MiB | native-backed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ReadAt | 672.9 | 9.063 ms | 45.57 | 3675.82 | 167.0 | 不适用 |
| ReadPageLease | 710.3 | 8.323 ms | 49.49 | 3897.24 | 156.0 | 10000 / 10000 |

同一次测试的默认槽位未允许并发 8 的 page lease，返回 `ErrUnavailable`；
不能把它与通过的 `ReadAt` 并发 8 数据放在同配置的对照结论中。
两种模式都使用 16 个 native payload 槽位后，重跑并发 8，各 10,000 次
（`rxe-lease-c8.HKNA1L/run.log`），没有 page lease 槽位不足或 fallback。

| SDK 读取方式 | 逻辑 MiB/s | P99.9 | 总 SDK CPU | Go allocs/op | Go B/op | SDK 采样 RSS MiB | native-backed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ReadAt | 2158.4 | 24.791 ms | 11.594 s | 44.95 | 3486.12 | 254.8 | 不适用 |
| ReadPageLease | 2171.7 | 24.556 ms | 4.928 s | 48.86 | 3709.41 | 188.8 | 10000 / 10000 |

这是单轮同机对照：page lease 减少了 SDK CPU 与采样 RSS，但 Go 分配略有增加。
不能用此数据推断物理 RDMA/NVMe 性能、JuiceFS 缓存长期持有 lease 的成本或
其他 Pool 策略的 P99.9。

#### Soft-RoCE 复制策略对照

SDK `699e39c1` 和重建后的 RDMA native 库，复用先前 JuiceFS 验收的
Monitor/OSD 二进制。在同一台 WSL 主机、相同的三 OSD 配置上，为每种策略
分别新建四 PG 的独占 Pool 和临时盘。强制 Soft-RoCE + file-backed SPDK
io_uring，16 MiB 种子集、并发 1/8、每例 128 次、每批 8 次，不启用备读。
三组各 16 个子测试均通过。下表为并发 8 的 4 MiB 逻辑吞吐（MiB/s），写入
不含随后 Delete，最后一列为同一写入区间的 SPDK bdev 层写放大。

| 策略 | 顺序读 | 随机读 | 单 Chunk 热读 | 写入 | 写 P99 | bdev 写放大 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1/1 | 1155.0 | 1142.7 | 1009.0 | 1349.4 | 30.62 ms | 1.00201× |
| 3/2 | 1640.4 | 1659.8 | 1716.8 | 577.1 | 67.00 ms | 3.00137× |
| 3/3 | 1589.3 | 1664.4 | 1681.7 | 550.0 | 68.22 ms | 3.00528× |

本次 3/2 仍并发发往三个成员；W=2 约束返回条件，不等于只写两份。
区间设备字节包含背景修复，不足以拆分前台和后台写入，也不能由单轮差异断言
3/2 更快。128 样本不报告 P99.9，四个种子 Chunk 不证明 PG 分布均匀；
RXE 仍只记录内核端口包计数，不从包数换算实际网络带宽或放大。CPU、分配量、
RSS、IOPS、P50/P95/P99 及原始指标见仓库同级 `.cache/heavy-client-v2.8AvhiK/`
中的 `rxe-repl-full-11.UKq9k2/run.log`、`rxe-repl-full-32.t7RV3N/run.log` 和
`rxe-repl-full-33.ihGxqY/run.log`。不是物理 RDMA/NVMe 性能。

#### Soft-RoCE 宽条带 EC

在同一 WSL 主机串行运行六 OSD 的 EC(4,2) 和十 OSD 的 EC(8,2)，使用
Soft-RoCE、file-backed SPDK io_uring 和独占临时盘。两组均先用 `4daf9a19`
SDK 验证首个数据槽位 OSD 被 SIGKILL 后的降级全量/范围读、拒绝新写入成功、
原盘重启后逐槽核对分片和删除。随后在单独的四 PG Pool 复用上节性能矩阵
二进制：16 MiB 种子集、并发 1/8、每例 128 次、每批 8 次、无备读。
两组各 16 个子测试通过。并发 8 的 4 MiB 逻辑吞吐如下（MiB/s）：

| 策略 | 顺序读 | 随机读 | 单 Chunk 热读 | 写入 | 写 P99 | bdev 写放大 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| EC(4,2) | 733.7 | 765.8 | 772.0 | 585.1 | 58.24 ms | 1.51838× |
| EC(8,2) | 445.2 | 421.0 | 449.4 | 390.2 | 147.71 ms | 1.28041× |

写吞吐不含 Delete；EC(4,2) 并发 8 写入子测试记录了两条 RDMA receive context
错误，随后完成，含清理仅 19.6 IOPS。EC(8,2) 测试通过后，WSL 在集群退出期
触发 OOM 并杀掉一台实验 OSD。结果不能证明无重试、稳定尾延迟或十 OSD 长期容量。
种子未验证均匀覆盖四 PG；不报告 P99.9，不用 RXE 端口包数推算实际网络字节，
也不与下方不同数据集及拓扑的 TCP 短跑直接比较。原始日志、二进制摘要和测试脚本
在仓库同级 `.cache/heavy-client-v2.8AvhiK/rxe-wide-ec.MpWiPy/`，成功日志分别为
`ec-4-2-mem2048/run.log` 和 `ec-8-2-mem2048/run.log`。

RDMA client 接收重投递改为先移除旧 WR ID，再登记新 ID，并处理重复 ID 和投递失败。
重编 ChunkServer 和 RDMA native 库后，六 OSD EC(4,2) 持久性三阶段与同配置
16 个性能子测试均通过，日志未再出现 receive context 缺失。并发 8 的 4 MiB
写入为 581.1 MiB/s，含清理为 89.2 IOPS。单轮复测不证明旧异常已确定归因，
也不构成性能优化结论。日志与二进制摘要在 `rdma-repost.8CVOia/ec42.tm4xkF/`。

在 WSL 上，`e9c05b28` 的数据路径通过了 TCP + file-backed SPDK io_uring 短跑：
10 个同机 OSD，每个 Pool 16 PG，种子集 256 MiB，每例 128 次 4 MiB 操作，
并发度 1 和 8，未启用 Backup Read，无慢节点注入。并发 8 的逻辑吞吐如下（MiB/s）：

| 策略 | 顺序读 | 随机读 | 单 Chunk 热读 | 写入 |
| --- | ---: | ---: | ---: | ---: |
| 1/1 | 3459.0 | 4230.8 | 2168.2 | 1313.0 |
| 2/2 | 3337.1 | 3788.8 | 2834.5 | 1045.8 |
| 3/3 | 3712.6 | 3732.6 | 3649.8 | 742.3 |
| 3/2 | 3429.7 | 3984.8 | 3594.3 | 731.1 |
| EC 4+2 | 1347.1 | 1327.9 | 1381.4 | 656.8 |
| EC 8+2 | 908.7 | 1114.0 | 731.0 | 388.8 |

这是单次短跑，不是物理硬件、长期稳定性或备读收益的证据。写入吞吐不含随后
删除，原始日志另外报告含删除的 IOPS、CPU 时间、P50/P95/P99。未测量实际网卡／
磁盘字节、分配量或 P99.9。WSL 原始日志保存在仓库同级的
`.cache/heavy-client-v2.8AvhiK/perf-tcp.qdBcQd/`。

慢节点对照另用 `sdk/go` 中的 `TestLiveBackupReadWithPausedPrimary`。仅在可暂停
进程的专用单 PG `3/3` 集群运行，传入 `OMNISTORE_IMMUTABLE_TEST_MONITOR`、
`OMNISTORE_IMMUTABLE_TEST_POOL`、`OMNISTORE_IMMUTABLE_TEST_TRANSPORT`、
`OMNISTORE_BACKUP_TEST_OSD` 及同一 PID 命名空间的
`OMNISTORE_BACKUP_TEST_PEER_PID`，后两项须指向同一个专用 OSD。测试让该节点
成为首选，暂停进程，校验完整 4 MiB 读回；恢复后检查迟到响应没有覆盖调用方
Buffer。每次开启备读时要求恰好发出一个备读且该备读获胜。

在 WSL + file-backed SPDK io_uring 中，每种传输各运行 30 组开关对照。
两组都在发送读请求前暂停同一个首选 OSD，并用同样的 200 ms 定时器放行；
开启备读时额外使用 5 ms 阈值和 1 个预算。记录的是单次逻辑读取延迟，
不包含随后等待节点恢复和检查调用方 Buffer 的时间。

| 传输 | 关闭：中位数（最小–最大） | 开启：中位数（最小–最大） |
| --- | ---: | ---: |
| TCP | 203.22 ms（202.28–208.53） | 8.41 ms（7.29–12.08） |
| Soft-RoCE | 205.72 ms（205.27–211.02） | 10.59 ms（9.98–11.44） |

开启时 60/60 次由唯一的备读获胜，且首选副本恢复后没有覆盖调用方 Buffer。
这是单请求受控暂停结果，不代表健康负载、高并发尾延迟或物理 RDMA/NVMe 性能。
原始日志与二进制哈希在仓库同级的
`.cache/heavy-client-v2.8AvhiK/da5a7d2d-acceptance/backup-matched/`。

### JuiceFS 后端对比

在 JuiceFS 仓库同一台 AMD64 主机上分别执行 `make benchmark.omnistore` 和
`make benchmark.rados`。两者使用同一 JuiceFS 工作区，并依次用官方
`juicefs bench` 测 FUSE、用 `juicefs objbench --storage s3` 测 Gateway。
FUSE 与 Gateway 各自使用独立 Redis DB，按同一访问路径比较两种后端。

性能测试默认参数：

```text
PG 数量：8
副本数：3
大文件：64 MiB
小文件：128 KiB × 100
并发：4 线程
JuiceFS block size：4 MiB
benchmark IO：1 MiB
OSD 后端：TCP + SPDK io_uring 文件后端
```

可以通过环境变量调整，例如：

```bash
OMNISTORE_PERF_PG_COUNT=8 \
OMNISTORE_PERF_THREADS=4 \
OMNISTORE_PERF_BIG_FILE_SIZE=256M \
  make benchmark.omnistore
```

性能结果和 Compose 日志默认写入 `tests/results/`，该目录不提交 Git。

`make performance SUITE=jfs-rados` 使用固定版本的原生 AMD64 Ceph Umbrella 21.2.0 镜像启动三节点 RADOS 对照集群：
独立运行 3 个 Monitor 容器和 3 个文件型 OSD 容器，数据副本数为 3、PG 数为 8。
它与 OmniStore 的三 Monitor、三 OSD 测试拓扑保持一致，用于 Docker Desktop 上的相对性能
对比；RADOS benchmark 不额外启动 Manager，避免引入 OmniStore 没有的常驻数据路径组件，
仍不等同于生产环境的独立物理主机和裸盘部署。

## 磁盘保护

每轮集成测试使用独立的 Compose project 和数据卷，不会复用开发集群的数据。
测试脚本会在启动、构建和测试阶段检查磁盘剩余空间，默认低于 8 GiB 时停止本轮
测试。编译依赖和 Go 缓存可以复用，但测试数据卷会在退出时清理。

Docker Desktop 主要用于功能验证。真实 NVMe、RDMA 和生产级性能需要在 Linux
主机及对应硬件上验证。
