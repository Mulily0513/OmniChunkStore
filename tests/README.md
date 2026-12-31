# OmniStore 测试体系

OmniStore 的测试按测试性质分为四类：

```text
Unit          单元测试
Integration   集成测试
Robustness    故障恢复与数据正确性测试
Performance   性能测试
```

TCP 集群测试使用 Docker 和 `deploy/docker/compose/runtime.yml` 启动真实的
OmniStore Monitor/OSD。RDMA/NVMe 集成使用独立的 QEMU/KVM 来宾环境。
JuiceFS 可以复用这两套实验环境，但本仓库不依赖 JuiceFS 构建和运行原生测试。
基础部署不依赖测试目录。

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
│   ├── run.sh                  # TCP 原生集成
│   ├── execute.sh
│   ├── cluster/
│   ├── sdk/
│   └── localstore/
├── performance/
│   └── immutable/              # 原生 SDK 基准
├── robustness/
│   ├── mutable/                # Mutable 流量、模型和验证
│   ├── immutable/              # Immutable 流量、模型和验证
│   ├── history/                # 共用持久化操作历史
│   ├── traffic/                # 共用执行器和流量调度
│   ├── fault/                  # 共用故障注入
│   ├── report/
│   ├── run-matrix.sh           # 按 Backend、Pool、Profile 分发
│   ├── run.sh                  # 选择类型或顺序运行两种
│   └── execute.sh              # 故障场景生命周期
├── infrastructure/
│   ├── common/                 # Compose 集群、构建缓存及配置
│   └── rdma-nvme/              # QEMU/KVM、VFIO 和 Soft-RoCE 共享环境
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
| `integration` | `mutable`、`immutable`、`node-launcher`、`localstore-spdk` | 双后端原生 SDK；节点启动和 LocalStore 是 TCP 专属夹具 |
| `robustness` | `mutable`、`immutable` | 双后端故障恢复，各用独立测试集群 |
| `performance` | `immutable` | 原生 Immutable SDK 压测；默认启动 TCP + SPDK `io_uring` 集群 |

[GitHub Actions](../.github/workflows/ci.yml) 在 PR 和分支推送上运行 Unit（含 Protocol Check）、
双后端 Integration、双后端 Robustness Smoke；定时任务改用 `PROFILE=full`，
延长并发流量阶段。各检查独立上传日志，不需要 JuiceFS 源码或二进制。
手动触发时可选 `integration_only` 单独运行集成测试，不改变常规 CI。

Integration 和 Robustness 默认 `BACKEND=all SUITE=all`；可选择 `tcp-uring` 或
`rdma-nvme`。Integration 只走正常生命周期，RDMA 额外验证 Native DMA Lease。
TCP Node Launcher 是独立的小型夹具，本地和 CI 均默认每 OSD 两个 Shard，需至少四个可用 CPU。
可用 `OMNISTORE_NODE_TEST_SHARDS` 显式覆盖；单 Shard 时不具备 Wrong-Shard 验证条件。
注入过期 Shard 路由的场景只在 TCP Robustness Full 的 Launcher 故障运行中执行。
Robustness 默认 `PROFILE=full`；`smoke` 只跑两池的副本故障与恢复。
`FAULT` 可单独指定场景；`network-isolate` 在 TCP 下执行真实隔离验证，在默认同机 RDMA
夹具下记录 `BLOCKED`（退出码 `78`）；`rdma-lifecycle` 仅限 RDMA Mutable，`write-interrupt`
与 `shared-read-slot-fallback` 仅限 RDMA Immutable，`majority-loss` 仅限 Mutable，
`capacity` 与 `disk-corruption` 支持两种后端的 Immutable 池，`localstore-recovery` 仅限 TCP Immutable。
`SUITE=all` 选择适用池，但后端专属故障需要显式选择相应 `BACKEND`。
容量用例使用独立的 1 GiB 测试盘，要求 OSD 记录真实 ENOSPC，随后在原盘上重启并校验已确认写入。
`disk-corruption` 在两种后端的隔离 Immutable 测试盘上仅修改 OSD 3 上一个已知数据字节。
逐副本确认一个校验失败、两个内容正确，再验证 SDK 确实切换副本；恢复原字节后再次遍历三个副本。
这不等同于验证自动副本修复。
`rdma-lifecycle` 在隔离的 QEMU guest 内确认对端 OSD 被杀死并同盘重新打开，
核对同一客户端 PID 的新旧 QP、已确认的数据以及恢复后的新读写。
这不等同于 RDMA 网络分区测试。
`monitor-failover` 仅限 `BACKEND=tcp-uring`，验证三 Monitor 控制面，不计作数据面或 SPDK 验证。
`node-launcher` 同样只使用 TCP 夹具，可通过 `FAULT=node-launcher` 独立复跑。
常规 TCP Full 将两项控制夹具都写入统一的 `matrix.json`，每项必须有自己的完成证据。
GitHub Actions 的 PR 和 push 默认跑 Robustness Smoke；定时任务选 Full。
手动 `workflow_dispatch` 可指定 `backend`、`suite`、`profile`、`fault` 和 `seed`。
单跑 `node-launcher` 或 `monitor-failover` 时，选择 `tcp-uring` 和 `mutable`（或 `all`）。
RDMA 夹具要求 runner 提供 `/dev/kvm`；虚拟 NVMe 和 Soft-RoCE 不等同于物理硬件验收。
当前覆盖边界和实际验证见 [测试审计](TEST-AUDIT.md)。

Robustness Full 的 Immutable RDMA 共享读槽场景要求在真实 RXE 数据路径上执行具名
测试并输出 `PASS`。默认 QEMU 夹具不能验证 RDMA 网络隔离：Full 将 Mutable 和
Immutable 两项网络隔离分别列入 `matrix.json` 的 `hardware_deferred`，不计作通过。
显式选择 `PROFILE=hardware BACKEND=rdma-nvme` 或指定 RDMA `FAULT=network-isolate`
时，当前夹具返回 `BLOCKED` 和非零退出码。
需要能独立隔离对端的 RDMA 拓扑，且必须证实实际数据请求受阻、恢复后重新可达。
`matrix.json` 分开列出不适用项；它们不属于要求执行的用例数，不能用于抵消 `BLOCKED`。
缺失、重复和错配的结果，以及不同提交、种子或起止源码指纹不一致的结果，都不能通过矩阵。
日常集群 Smoke 不选这两项；Unit 在 PR 和推送时运行 Robustness 历史、模型、
Validator 和窗口策略单测。
压测默认启动 TCP 集群，手动挂接 RDMA 集群时须另行配置客户端。

NVMe 路径需要 KVM、QEMU、`cloud-localds` 和 `genisoimage`。控制面走 TCP/gRPC，数据面强制 Soft-RoCE，三个 OSD 通过 SPDK/VFIO 各使用一块 QEMU 模拟的 PCIe NVMe。这验证功能，不代表物理硬件性能。
Ubuntu 来宾基础镜像按官方 SHA-256 存于 `OMNISTORE_NVME_IMAGE_CACHE_DIR`
（默认 `~/.cache/omnistore/rdma-nvme`，遵循 `XDG_CACHE_HOME`）。仅复用基础镜像；每个
用例仍使用独立来宾写层和 NVMe 测试盘，使用的基础镜像摘要保存在 `cloud-image-sha256.txt`。
双后端的 SDK Integration 默认使用三个 OSD、每 OSD 两个 Shard、每池八个 PG 和三副本。
TCP 优先为各 OSD 选不重叠的核组；在四 vCPU runner 上，不同容器可复用核组，
每个 OSD 内的 Shard 仍各占一个独立的核，不缩减拓扑。
RDMA guest 默认使用六个 vCPU。拓扑断言读取实际 PG/OSD Map，核对各 Shard 至少管理两个 PG、
各 PG 均可用且拥有正确的副本和后端端点。Mutable 使用 12 GiB 逻辑测试盘，容纳每 PG 的
1 GiB Raft 日志 Blob 及存储元数据；TCP 文件创建为稀疏文件。
`TestLiveMultiPG` 记录逐 PG 实际读写和逐 OSD 的直接 RPC，检查 Wrong-Shard 拒绝、
Immutable 三副本内容及删除状态。两个后端均正常停止 OSD，并用原盘重开复核数据。
Mutable 基线还核对每个 OSD 的逐 PG Apply 滞后归零，不绕过 Raft 的 Leader 读限制。
Mutable 夹具在重开后加一个 Immutable 池，在同一组 OSD 上验证两个池的相同二进制对象键
可以独立写入、读取、删除。
场景不主动注入故障；Robustness 的 guest 配置保持原样。
LocalStore smoke 的容量拒绝、刷盘失败和部分写入恢复仅从 `localstore-recovery` 健壮性场景执行。

```bash
make unit SUITE=localstore
make integration BACKEND=tcp-uring
make integration BACKEND=rdma-nvme
make integration SUITE=immutable BACKEND=rdma-nvme
make robustness BACKEND=tcp-uring PROFILE=smoke
make robustness SUITE=immutable BACKEND=rdma-nvme PROFILE=full
make robustness SUITE=mutable BACKEND=rdma-nvme FAULT=rdma-lifecycle
make robustness SUITE=immutable BACKEND=rdma-nvme FAULT=write-interrupt
make robustness SUITE=immutable BACKEND=rdma-nvme FAULT=pause-resume
make robustness SUITE=mutable FAULT=majority-loss
make robustness SUITE=immutable BACKEND=all FAULT=capacity
make robustness SUITE=immutable BACKEND=all FAULT=disk-corruption
make robustness BACKEND=tcp-uring FAULT=monitor-failover
make performance SUITE=immutable
```


RDMA 服务端 ACK 注入是独立实验模式。先用同一版本的正常 NVMe 测试生成专用 payload，
再在隔离源码副本应用 `tests/robustness/fault/rdma-commit-ack-drop.patch` 并重编 ChunkServer。
只替换该测试 payload 的 `bin/chunkserver`，不得部署或发布注入版本。使用以下命令；
它会拒绝普通二进制，并比对服务端丢弃记录和实际读回的 ChunkID/OSD：

```bash
OMNISTORE_NVME_SERVER_ACK_FAILPOINT=1 OMNISTORE_NVME_WORK_DIR=/path/to/dedicated-lab \
  make robustness BACKEND=rdma-nvme SUITE=immutable FAULT=write-interrupt
```

服务端日志标识为 `TEST_OMNI_RDMA_DROP_WRITE_ACK`，同时用于实验的 3/2 COMMIT 与
3/3 PUT。未指定实验模式时，`write-interrupt` 使用普通构建，在 SDK 接收边界丢弃响应。
故障恢复的契约与参数见 [robustness/README.md](robustness/README.md)。

JuiceFS 的 FUSE、Gateway、适配器和基准测试使用 [JuiceFS 入口](https://github.com/Mulily0513/juicefs/tree/omnistore-integration/integration/omnistore)，复用本仓库的集群环境。覆盖范围和迁移验证见 [迁移清单](OWNERSHIP-MIGRATION.md)。
默认 Docker seccomp 会拦截 `io_uring`，导致 OSD 在 mkfs 阶段退出，Monitor 只能返回 `noOsdsExist`。
测试入口从固定且校验过的 Moby 默认 profile 放行三个 `io_uring` 系统调用，只应用到执行存储测试的临时容器。
原生测试主机需要 `curl`、`jq`、`shasum`，并且 Linux 内核允许 `io_uring`；不需要 `/dev/fuse`。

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
│   └── omnistore-test-cluster.yml # Monitor、OSD 和网络覆盖
└── config/omnistore-test-cluster/ # 测试集群配置
```

`tests/infrastructure/rdma-nvme/` 提供可由原生 SDK 测试和 JuiceFS 复用的来宾环境。消费方提供场景回调、测试客户端和它自己的依赖，例如 FUSE、S3 客户端和 Redis。

具体测试入口先设置场景参数，再调用 `tests/lib/orchestrate.sh`。编排器完成集群
启动、就绪检查和 Pool/PG 初始化后，调用同目录下的 `execute.sh` 执行实际测试。
这样“测试选择”和“测试环境生命周期”不会混在一起。

## 性能测试

### 直接测量 Immutable Chunk

在专用集群中先创建目标 Immutable Pool，确认 PG 全部就绪。针对不同副本或 EC
策略重复以下命令；测试会写入数据并在结束时删除自己创建的 Chunk：

```sh
cd tests/integration/sdk/go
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

JuiceFS 仓库中的 `make benchmark.rados` 使用固定版本的原生 AMD64 Ceph Umbrella 21.2.0 镜像启动三节点 RADOS 对照集群：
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
