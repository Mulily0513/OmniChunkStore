# OmniStore 故障恢复测试

使用独立 Compose 或 QEMU 测试集群，验证 Mutable 和 Immutable Pool 的故障行为与数据正确性。
测试共用故障注入、历史记录和集群编排，不共用存储语义模型。

## 入口

在仓库根目录执行：

```bash
make robustness PROFILE=smoke
make robustness PROFILE=full BACKEND=tcp-uring
make robustness PROFILE=full BACKEND=rdma-nvme SUITE=mutable FAULT=process-kill SEED=1
```

各用例串行使用独立的新集群及测试盘。矩阵继续收集用例结果，并在存在失败或
受阻场景时返回非零状态。Compose 用例由 `tests/lib/orchestrate.sh` 清理，
RDMA 用例由 QEMU 入口清理临时盘；日志默认保留在 `tests/results/`，已有开发
集群和共享构建缓存不删除。

## 职责与目录

```text
robustness/
├── mutable/
│   ├── traffic/workload.go     # WriteAt 覆盖与读取
│   ├── model/                  # 确认写入及未知结果候选值
│   ├── validate/               # SDK 恢复后大小和内容校验
│   ├── replica-check.sh        # 收敛、干净停机、逐盘校验编排
│   └── replica_check.cc        # 测试盘上的实际 LocalStore 恢复读取
├── immutable/
│   ├── traffic/workload.go     # SDK 分配 ID、读取、删除及不可见验证
│   ├── model/                  # 唯一内容、发布结果和永久删除
│   └── validate/               # 校验确认数据和删除结果；不重放未知 Put
├── history/                    # 严格 JSONL 解析、操作结果与错误分类
├── traffic/                    # CLI、独立数据集、并发调度与模型分发
├── fault/                      # 共用进程、网络及保留数据卷重启
├── policy/                     # 故障窗口划分、最低采样和读写门槛
├── report/report.sh            # 分类型操作计数
├── execute.sh                  # 流量 → 故障 → 恢复 → 验证
├── run.sh                      # 选择 Pool 类型，调用公共集群编排
├── run-matrix.sh               # Backend / Pool / Fault 编排及验收
├── go.mod
└── go.sum
```

```mermaid
flowchart LR
    A[全新集群与指定类型 Pool] --> B[写入并校验 Baseline]
    B --> C[Active 与独立 Baseline 读流量期间注入故障]
    C --> D[原节点恢复与就绪检查]
    D --> E[分别验证 Baseline、Active 以及独立的 Recovery]
    E --> F[收集诊断并清理本次集群]
```

## 两种验证契约

| 项目 | Mutable | Immutable |
| --- | --- | --- |
| 写入 | 单 worker 同一对象，确定性全块及范围覆盖；有未知写入后冻结该对象并换新对象 | 每步由 SDK 分配新 ChunkID 并记录确认的引用 |
| 成功写入 | 恢复后保留最终确认内容，允许后续超时写入的已记录候选值 | 确认创建必须仍可读取，内容不能改变 |
| 未知结果 | 写入可能已提交；只有未被确认覆盖的候选保留，明确拒绝不会进入候选 | 不发布未知结果，不重用旧 ID |
| 删除 | Active 每个对象完成 128 次确认写入后删除；Recovery 另用独立对象验证删除 | 每四步删除一个 ID，验证不可见 |
| 冲突 | 通用流量由单 worker 独占对象；独立夹具验证多客户端并发读写 | 同一 ID 的重复 PUT 和 tombstone 防复活由 RPC 测试验证 |
| 恢复 | 原有 Mutable/Raft 恢复路径 | 固定三副本成员全部回来后验证 |

Immutable 验证器不会通过重新 Put 来修复“已经确认、后来丢失”的数据。
确认删除后，验证器检查 Stat 和 Read 均不可见；迟到 PUT 的拒绝语义由存储层测试覆盖。
超时 Delete 允许对象仍是原内容或已经不可见，不允许变成其他内容。

Immutable 并发故障用例另建 Delete 专用数据集，不修改受保护的 Baseline。独立
Delete Worker 不依赖同期 Put 成功；缺少完全落在已确认故障窗口内的 Delete 样本，
或三副本未齐时错误返回成功，都会让验证失败。恢复后要求幂等重试并直接检查各副本的
删除状态，向各副本重放迟到写入必须被 tombstone 拒绝。

Mutable Snapshot 使用显式 `logical_size`，合法零长度不能当作字段缺失。缺少该字段的
旧版对象数据或现存对象检查回复会报 `EPROTO`，不会按 4 MiB 安装；当前不支持混合版本
快照交换或滚动升级。LocalStore 测试验证空、非满、非对齐和全 4 MiB 对象安装后的
长度及内容，并在同盘关停重开后复核。

## 故障和参数

```bash
OMNISTORE_ROBUSTNESS_FAULT=network-isolate make robustness SUITE=immutable
OMNISTORE_ROBUSTNESS_FAULT=storage-restart make robustness SUITE=mutable
```

| 参数 | 默认值／含义 |
| --- | --- |
| `OMNISTORE_ROBUSTNESS_FAULT` | `process-kill`；另有 `process-stop`、`network-isolate`、`storage-restart` |
| `OMNISTORE_ROBUSTNESS_FAULT_SERVICE` | `omnistore-osd-1` |
| `OMNISTORE_ROBUSTNESS_PROCESS_DOWN_SEC` | Immutable 3 秒；Mutable 10 秒，以覆盖选主和实际读写窗口 |
| `OMNISTORE_ROBUSTNESS_ELECTION_GRACE` | Mutable 6 秒；仅统计选主宽限期之后开始且故障解除前结束的成功读写 |
| `OMNISTORE_ROBUSTNESS_NETWORK_DURATION` | 隔离 10 秒；恢复原 IP 和服务别名；从 Monitor 容器验证目标已公布 TCP 数据端口的可达→不可达→可达 |
| `OMNISTORE_ROBUSTNESS_PG_COUNT` | 8 PG |
| `OMNISTORE_ROBUSTNESS_PG_SIZE` | 3 副本 |
| `OMNISTORE_ROBUSTNESS_WORKLOAD_DURATION` | 90 秒流量 |
| `OMNISTORE_ROBUSTNESS_WORKERS` | 4 |
| `OMNISTORE_ROBUSTNESS_INTERVAL` | Mutable 10ms；Immutable 500ms，限制新块数量 |
| `OMNISTORE_ROBUSTNESS_OSD_DISK_SIZE` | 每 OSD：Mutable 12G；Immutable 4G |
| `OMNISTORE_ROBUSTNESS_FAULT_DELAY` | 流量启动 5 秒后检查确认写入，再注入故障 |
| `OMNISTORE_ROBUSTNESS_REQUEST_TIMEOUT` | 2s |
| `OMNISTORE_ROBUSTNESS_MAX_RETRIES` | 2 次 SDK 重试 |
| `SEED` | 默认 `1`；控制 Mutable 每 worker 的数据和偏移序列，写入种子保存在历史中 |
| `OMNISTORE_SDK_CONNECTIONS_PER_OSD` | 不设置时使用 SDK 默认值 4；显式值 1–64，同时作用于流量与恢复验证 |

默认 Immutable 流量使用小 payload，但本地 Blob 分配仍有粒度开销；
降低 interval 或延长运行时间时，应同步规划容量。不要用填满 Docker Desktop
整体磁盘的方式测试 ENOSPC。

`pause-resume` 先核实目标确实暂停，达到最短故障时长后还会等到窗口内
已经完成的变更请求达到采样门槛。采样等待有界，不要求这些请求成功；
可用性和错误 ACK 仍由策略独立判定。未采到足够请求时恢复目标并判失败。

## 结果与边界

每个 `case.json` 包含提交号、起止源码指纹、种子及单用例复跑命令。
用例执行期间若源码发生变化，即使脚本退出为 0 也不计为通过。
`matrix.json` 按 Backend、Pool 和故障名称核对全部预期用例，拒绝错配、重复、缺失和
跨版本结果。`NOT_APPLICABLE` 单列，不计入要求执行的用例数；适用但环境不足的用例
为 `BLOCKED`，整个命令返回非零。TCP Full 的 Launcher 和 Monitor 控制面用例也在矩阵中。
`fault-traffic.json` 按数据集、阶段和操作分类；独立 Recovery 对象的写入、内容读回和
删除必须出现在 `validating` 阶段，不能用 Active 恢复流量替代。
`cluster_ready_ms` 从故障解除计到拓扑就绪；`recovery_ms` 还包括拓扑就绪之后
发起并完成的首个成功 Baseline 读和首个成功 Active 写，以两者中较晚完成的为准。
超过恢复期限，或缺少任一成功，都不算恢复。跨就绪时刻的旧请求和稍后独立运行的
Recovery 夹具不能替代这两项证据。
本地实测、原始产物和环境限制见 [测试审计](../TEST-AUDIT.md)。

Mutable 连续流量用例在 SDK 校验之后，等待每个 PG 恢复到一个 Leader、两个
Follower，并检查三个 OSD 的本地 Commit/Apply Lag。随后干净停止这三个测试
OSD；使用同一测试盘的 LocalStore 重开路径，分别检查确切存在且内容唯一的
Baseline、Active 和 Recovery 对象的逻辑长度与 SHA-256。三个 OSD 的实际
PG、对象、大小和摘要记录必须一致。`mutable-replica-manifest.txt` 是模型
期望，`mutable-raft-*.prom.txt` 是状态采样，`mutable-replica-*.log` 是
逐盘结果。这不是用本地 Lag 证明全局 Raft 索引相等，也不把有多种合法
结果的对象选成“确定版本”；这些对象仍由 SDK 正确性模型验证。检查器会走
正常的 BlobStore 重开流程，只允许用于已停止的隔离测试盘，不是生产诊断工具。

通用故障流量保留 `topology-before.json`、`baseline-history.jsonl`、
`baseline-reads.jsonl`、`history.jsonl`、`recovery-history.jsonl`、
`fault-timeline.jsonl`、`fault-traffic.json` 和三个数据集各自的校验日志。
Baseline 不被 Active 或 Recovery 覆盖。针对本测试固定成员配置，注入前确认每个
PG 都包含目标 OSD，并拒绝不符合测试既定写入策略的拓扑。Immutable 预先写入
16 个 Chunk；注入前后直读每个基线块的三个副本，并在 `*-replica-validate.log`
记录实际覆盖的 PG。对象未强制分布到每个 PG，日志只报告真实覆盖。
只有开始和结束都在活动窗口内的请求才计入故障期。已确认的三副本全确认
配置在单副本离线时不得确认新 Put，并必须有历史数据读取成功。
`OMNISTORE_ROBUSTNESS_MIN_FAULT_SAMPLES` 默认 1，
`OMNISTORE_ROBUSTNESS_RECOVERY_TIMEOUT` 默认 90s；
`OMNISTORE_ROBUSTNESS_MIN_FAULT_SUCCESS` 默认 1，
`OMNISTORE_ROBUSTNESS_MAX_SUCCESS_GAP` 默认 4s（要求可用的数据集的最长无成功间隔）。
这些是正确性和可用性门槛，不是性能目标。
Mutable 三副本单节点故障要求宽限期后仍有真实读、写成功，
但通用窗口不代替专门的 Leader/多数派切换测试。Immutable 基线读取轮换全块、
头尾范围及跨 32 KiB 校验边界的范围，预期摘要来自故障前数据。
`storage-restart` 是同盘优雅重启入口，等同常规 `process-stop`；Full 无需重复跑，
独立的 LocalStore 重开用例覆盖另外的存储层故障。
RDMA 网络隔离在当前同机 RXE 夹具中为 `blocked`，不是通过或跳过；需要能独立
隔离 RDMA peers 的拓扑，并用实际数据请求验证链路受阻和恢复。

Mutable 恢复验证还运行独立的同对象并发夹具：两个客户端写不相交或重叠的
范围，第三个客户端并发读取，随后完整读回。夹具要求实际观测到重叠的写入
区间；独立字节模型枚举两写一读的可能顺序，只接受既符合实际请求先后约束、
又同时解释中间读和最终读的顺序。它不根据请求开始顺序推导提交顺序，也不
声称覆盖任意长度、多对象事务或带未知结果的并发历史。

这是受控单故障验证，不是完整线性一致性、掉电持久性或生产可用性认证。

### 可选：RDMA 同地址 OSD 重启

在独立的三 OSD Immutable 3/3 测试集群运行，不要指向共享或生产集群。
测试需要 RDMA 构建和一个双方都能访问的全新同步目录；进程管理由实验集群的操作者负责。

```bash
cd sdk/go
export OMNISTORE_IMMUTABLE_TEST_MONITOR=127.0.0.1:3333
export OMNISTORE_IMMUTABLE_TEST_POOL=1
export OMNISTORE_IMMUTABLE_TEST_TRANSPORT=rdma
OMNISTORE_RDMA_TEST_BARRIERS="$(mktemp -d)"
export OMNISTORE_RDMA_TEST_BARRIERS
printf '%s\n' "$OMNISTORE_RDMA_TEST_BARRIERS"
go test -tags omnistore_rdma -count=1 -v . -run '^TestLiveRDMAReadAfterOSDRestart$' -timeout 75s
```

1. 等待 `client-ready`：SDK 已写入 4 MiB 并直接从 OSD 1 读回。
2. 确认是本次实验的 OSD 1，发送 `SIGKILL` 并确认进程退出，再创建 `peer-stopped`。
3. 等待 `failure-observed`：对原端点的直接读取报告传输故障，且同一 SDK 已从存活副本读回数据。
4. 使用相同配置、磁盘、地址和端口重启 OSD 1，不运行 `mkfs`。确认节点重新注册后，创建 `peer-restarted`。
5. 以测试实际运行且 `PASS` 为准。测试会拒绝端点变化，直接从重启的 OSD 比对完整 payload，然后删除测试 Chunk。

### 可选：RDMA 3/3 写入中断与回收

在独占的三 OSD Immutable 3/3 单 PG 集群中，配置
`OMNISTORE_IMMUTABLE_TEST_MONITOR`、`OMNISTORE_IMMUTABLE_TEST_POOL` 和
`OMNISTORE_IMMUTABLE_TEST_TRANSPORT=rdma`，并创建全新的共享同步目录，导出为
`OMNISTORE_RDMA_WRITE_TEST_BARRIERS`。在 `sdk/go` 运行：

```bash
go test -tags omnistore_rdma -count=1 -v . -run '^TestLiveRDMAWriteInterruptedByOSDExit$' -timeout 75s
```

1. 等待 `client-ready`，确认是本次实验的 OSD ID 1。暂停它，确认进程处于停止态后创建 `peer-paused`。
2. 等待 `survivors-persisted`：同一写入仍在进行，两个存活副本已分别直接读回完整 4 MiB。立即强停暂停的进程，确认退出后创建 `peer-killed`。
3. 等待 `failure-observed`：SDK 返回结果未知，未返回 Chunk 引用。原盘重启 OSD 1，不运行 `mkfs`，注册后创建 `peer-restarted`。
4. 同一 SDK 必须用新 ChunkID 和写意图完成写入，回收旧尝试并验证三个 OSD 均拒绝旧请求重放，再逐副本读回新数据并删除。

本流程在 WSL Soft-RoCE + file-backed SPDK io_uring 通过，原生客户端实际收到
`RDMA_CM_EVENT_DISCONNECTED`（`rdma-write-interrupt.GpT2UN/run.log`）。这是对端
进程退出造成的真实连接中断，不代表已验证成功 COMMIT 的精确链路层响应丢失。

### 可选：RDMA 3/2 COMMIT 响应丢失

在独立的三 OSD Immutable 3/2 Pool 中，使用当前源码重新构建的
`libomnistore_rdma_native`，确保测试进程加载的是该版本：

```bash
cd sdk/go
OMNISTORE_IMMUTABLE_TEST_MONITOR=127.0.0.1:3333 \
OMNISTORE_IMMUTABLE_TEST_POOL=1 OMNISTORE_IMMUTABLE_TEST_TRANSPORT=rdma \
OMNISTORE_QUORUM_TEST_DROP_COMMIT_ACK=1 \
go test -tags omnistore_rdma -count=1 -v . -run '^TestLiveQuorumLostRDMACommitACK$' -timeout 65s
```

测试通过真实 RDMA 向 OSD 提交；收到第一条成功 `OWNED_COMMIT` 响应后，
在 Go 传输边界向 SDK 返回结果不明。测试分别检查禁止重试时不返回引用、
允许重试时发布新 ID、直接读回被丢弃 ACK 对应的已提交字节，以及幂等回收
与迟到重放防复活。它不模拟链路层丢包或丢失 RDMA completion。

在 `48ad34ce` 重编的原生库和 ChunkServer 上，以上两个子用例均重新通过。同一套
WSL Soft-RoCE + file-backed SPDK io_uring 集群先通过四项 `datardma` 原生回归：
多端点并行；对端暂停导致 deadline 后、恢复后同一 handle 可用；对端暂停且有挂起
请求时可取消及关闭；持有 4 MiB 注册发送槽时取消，不会提前循环使用该槽。
这些测试暂停独占实验 OSD，未注入精确的网络 ACK 丢失，也未证明生产长尾行为。
运行脚本、版本、摘要和日志在 WSL 的 `rdma-final-faults.sjwcM9`。

要在 RDMA 回包实际发送前注入，请只在独立实验源码副本应用
`git apply tests/robustness/fault/rdma-commit-ack-drop.patch`，重新构建 ChunkServer。
三台实验 OSD 与 SDK 测试进程须共享一个全新的 `/lab/markers` 目录。用实验二进制
启动 OSD，并在上述命令额外导出
`OMNISTORE_QUORUM_TEST_COMMIT_ACK_MARKERS=/lab/markers`。SDK 不再丢弃收到的回包；
它在首次写入前创建 ChunkID 标记，首个已持久化 COMMIT 的 RDMA 服务端原子消费标记，
记录 `TEST_OMNI_RDMA_DROP_COMMIT_ACK`，然后在序列化和 SEND 前直接释放回包任务。
验证两条服务端记录分别对应两个子用例，且标记目录为空。不要发布注入版本。

WSL Soft-RoCE + file-backed SPDK io_uring 中，两种注入模式均通过
（`rdma-commit-pre-send.uB09SO/run.log`）。预发送测试观察到另一副本正常回复、
SDK 对缺失回包实际超时，并从被抑制的 OSD 直读验证已提交字节。不重试返回
`ErrUnknownOutcome` 且不发布引用；允许重试时只发布新 ChunkID。该用例不模拟
硬件丢包或丢失 HCA completion。

### 可选：单 Monitor 崩溃与 ChunkID 高水位恢复

使用独立的单 Monitor（内嵌 etcd）和三 OSD Immutable 3/3 Pool。
两端共享一个全新的同步目录；下面以原生 RDMA 构建为例：

```bash
cd sdk/go
export OMNISTORE_IMMUTABLE_TEST_MONITOR=127.0.0.1:3333
export OMNISTORE_IMMUTABLE_TEST_POOL=1 OMNISTORE_IMMUTABLE_TEST_TRANSPORT=rdma
OMNISTORE_MONITOR_RESTART_TEST_BARRIERS="$(mktemp -d)"
export OMNISTORE_MONITOR_RESTART_TEST_BARRIERS
printf '%s\n' "$OMNISTORE_MONITOR_RESTART_TEST_BARRIERS"
go test -tags omnistore_rdma -count=1 -v . -run '^TestLiveMonitorRestartPreservesImmutablePlacementAndIDs$' -timeout 75s
```

1. 等待 `client-ready` 后，只对本次实验的 Monitor 发送 `SIGKILL`，确认退出后创建 `monitor-stopped`。不停止 OSD。
2. 等待 `offline-verified`，表示无法申请新区间，且三个已知 OSD 端点均读回原数据。
3. 用同一配置和 etcd 数据目录重启 Monitor。PG Map 恢复后创建 `monitor-restarted`。
4. 以实际运行且 `PASS` 为准。旧 SDK 必须重新取得不重叠的区间，新 SDK 必须重建相同路由、读旧数据、写读新数据。停机期间使用已知端点直读，不证明 SDK 路由缓存过期后仍可调用公开读取接口。

### 修复与删除交错

`test_immutable` 的 SPDK 持久化用例覆盖两种目标端顺序：修复已经进入写入时，
并发删除返回 `-EBUSY`；逐字节读回修复数据后重试删除，删除完成前到达的修复
返回 `-EBUSY`，墓碑落盘后的重放返回 `-ESTALE`。最终 `Stat` 返回不存在，目标
也不会被选作修复源。该用例在 WSL 的文件后端 SPDK io_uring 通过
（`delete-repair-order.s1VNVk/verified.log`）；它验证目标端互斥和重放，不代表
跨节点删除原子性或同时跨多个分片的并发覆盖。

### RDMA 共享读槽耗尽

该用例纳入 Immutable RDMA Full，也可独立执行：

```bash
make robustness BACKEND=rdma-nvme SUITE=immutable FAULT=shared-read-slot-fallback
```

QEMU 实验室要求具名 Go 测试输出 `PASS`，仅编译成功或测试 `Skip` 不算通过。

准备独占的 Immutable 3/3 单 PG Pool 和 RDMA 数据端点，设置
`OMNISTORE_IMMUTABLE_TEST_MONITOR`、`OMNISTORE_IMMUTABLE_TEST_POOL` 和
`OMNISTORE_IMMUTABLE_TEST_TRANSPORT=rdma`，在 `sdk/go` 执行：

```bash
go test -tags omnistore_rdma -count=5 -v . -run '^TestLiveRDMASharedReadSlotFallback$' -timeout 90s
```

读取客户端配置三个注册槽，保留一个专用读槽和一个专用写槽。用 1 MiB 范围
读取占住唯一共享槽，验证后续页读取通过同一 RDMA 路径返回非注册缓冲区并标记
槽位不足。释放共享槽后，下一次页读取恢复注册缓冲区；同时逐字节验证仍持有的
回退数据没有被覆盖。该用例不验证所有注册读写槽同时耗尽。

### 可选：EC 双分片故障与低于 K 的读取

使用独占的 `4+2` 或 `8+2` 单 PG Pool。设置
`OMNISTORE_IMMUTABLE_TEST_MONITOR`、`OMNISTORE_IMMUTABLE_TEST_POOL`、
`OMNISTORE_IMMUTABLE_TEST_TRANSPORT=rdma`，并将 `OMNISTORE_EC_TEST_REF_FILE`
指向本轮新建目录下的文件。在 `sdk/go` 对各阶段分别运行：

```bash
OMNISTORE_EC_TEST_PHASE="$phase" \
go test -tags omnistore_rdma -count=1 -v . -run '^TestLiveErasureDurability$' -timeout 42s
```

1. `write`：记录有序 PG 成员列表；写入并逐槽直接比对分片，保存 Chunk 引用。
2. `degraded`：停止两个数据槽 OSD，确认只剩 K 个可用槽。完整读和范围读均需逐字节匹配；新写不得成功或返回引用。
3. `insufficient`：再停止一个数据槽 OSD，确认只剩 K−1 个可用槽。完整读和范围读均须返回 `ErrUnavailable`、零字节，并保持目标缓冲区不变。
4. `restart`：用原 ID、原盘、原地址逐个重启，不运行 `mkfs`。如果 Monitor 已把离线成员标为 `OUT`，在它重新上线后只对同一 ID 执行 `omnistorectl osd in <id>`。确认有序成员列表不变，再逐槽核对原数据、执行删除并验证 `Stat` 返回不存在。

这个流程只验证双故障读取、低于 K 的失败语义及原盘重启，不验证丢盘后的分片重建或成员替换。

Immutable V1 不设 Primary，也不支持永久丢盘替换或在线成员变更。恢复测试保留
原数据卷并让原节点返回，不将这些尚未实现的能力算作通过。
`storage-restart` 只是保留磁盘的进程重启，不注入真实 I/O 错误。
此入口不覆盖精确的本地数据/元数据刷盘崩溃窗口、Flush 失败、受控 ENOSPC 或反复随机故障。

## 验证记录与入口

模型／验证器／历史记录单测、`go test -race ./...`、`go vet ./...` 和 Shell
语法检查通过，并已接入 `make unit`。

最新冻结树验收矩阵、单用例产物路径、负向自检结果、修复记录及已知限制统一维护在
[测试审计](../TEST-AUDIT.md)；本文件不再重复保存早期短测失败快照。
