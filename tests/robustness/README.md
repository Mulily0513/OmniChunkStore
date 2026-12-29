# OmniStore 故障恢复测试

使用真实 Docker 集群，分别验证 Mutable 和 Immutable Pool 的数据正确性。
测试共用故障注入、历史记录和集群编排，不共用存储语义模型。

## 入口

在仓库根目录执行：

```bash
make robustness SUITE=mutable
make robustness SUITE=immutable
make robustness                 # Mutable 清理完成后，再启动 Immutable
```

每套使用独立的新集群和数据卷。任何阶段失败都会返回非零状态，组合入口
在第一套失败时停止。日志保留在 `tests/results/<run-id>/`，临时容器、网络和
数据卷由 `tests/lib/orchestrate.sh` 清理；已有开发集群和共享构建缓存不删除。

## 职责与目录

```text
robustness/
├── mutable/
│   ├── traffic/workload.go     # WriteAt 覆盖与读取
│   ├── model/                  # 确认写入及未知结果候选值
│   └── validate/               # 恢复后大小和内容校验
├── immutable/
│   ├── traffic/workload.go     # SDK 分配 ID、读取、删除及不可见验证
│   ├── model/                  # 唯一内容、发布结果和永久删除
│   └── validate/               # 校验确认数据和删除结果；不重放未知 Put
├── history/                    # 共用 JSONL 格式和持久化记录器
├── traffic/                    # 共用 CLI、并发调度与模型分发
├── fault/                      # 共用进程、网络及保留数据卷重启
├── report/report.sh            # 分类型操作计数
├── execute.sh                  # 流量 → 故障 → 恢复 → 验证
├── run.sh                      # 选择 Pool 类型，调用公共集群编排
├── go.mod
└── go.sum
```

```mermaid
flowchart LR
    A[全新集群与指定类型 Pool] --> B[产生已确认写入]
    B --> C[持续流量期间注入故障]
    C --> D[原节点恢复与就绪检查]
    D --> E[对应模型验证与报告]
    E --> F[收集诊断并清理本次集群]
```

## 两种验证契约

| 项目 | Mutable | Immutable |
| --- | --- | --- |
| 写入 | 每个 worker 连续覆盖自己拥有的同一 Chunk | 每步由 SDK 分配新 ChunkID 并记录确认的引用 |
| 成功写入 | 恢复后保留最终确认内容，允许后续超时写入的已记录候选值 | 确认创建必须仍可读取，内容不能改变 |
| 未知结果 | 超时写入可能已提交，不等于未写入 | 不发布未知结果，不重用旧 ID |
| 删除 | 当前流量不生成删除 | 每四步删除一个 ID，验证不可见 |
| 冲突 | 当前模型为单 worker 拥有一个 ID | 同一 ID 的重复 PUT 和 tombstone 防复活由 RPC 测试验证 |
| 恢复 | 原有 Mutable/Raft 恢复路径 | 固定三副本成员全部回来后验证 |

Immutable 验证器不会通过重新 Put 来修复“已经确认、后来丢失”的数据。
确认删除后，验证器检查 Stat 和 Read 均不可见；迟到 PUT 的拒绝语义由存储层测试覆盖。
超时 Delete 允许对象仍是原内容或已经不可见，不允许变成其他内容。

## 故障和参数

```bash
OMNISTORE_ROBUSTNESS_FAULT=network-isolate make robustness SUITE=immutable
OMNISTORE_ROBUSTNESS_FAULT=storage-restart make robustness SUITE=mutable
```

| 参数 | 默认值／含义 |
| --- | --- |
| `OMNISTORE_ROBUSTNESS_FAULT` | `process-kill`；另有 `process-stop`、`network-isolate`、`storage-restart` |
| `OMNISTORE_ROBUSTNESS_FAULT_SERVICE` | `omnistore-osd-1` |
| `OMNISTORE_ROBUSTNESS_PROCESS_DOWN_SEC` | 进程停止后等待 3 秒再启动 |
| `OMNISTORE_ROBUSTNESS_NETWORK_DURATION` | 隔离 10 秒；恢复原 IP 和服务别名 |
| `OMNISTORE_ROBUSTNESS_PG_COUNT` | 8 PG |
| `OMNISTORE_ROBUSTNESS_PG_SIZE` | 3 副本 |
| `OMNISTORE_ROBUSTNESS_WORKLOAD_DURATION` | 90 秒流量 |
| `OMNISTORE_ROBUSTNESS_WORKERS` | 4 |
| `OMNISTORE_ROBUSTNESS_INTERVAL` | Mutable 10ms；Immutable 500ms，限制新块数量 |
| `OMNISTORE_ROBUSTNESS_OSD_DISK_SIZE` | 每 OSD：Mutable 12G；Immutable 4G |
| `OMNISTORE_ROBUSTNESS_FAULT_DELAY` | 流量启动 5 秒后检查确认写入，再注入故障 |
| `OMNISTORE_ROBUSTNESS_REQUEST_TIMEOUT` | 2s |
| `OMNISTORE_ROBUSTNESS_MAX_RETRIES` | 2 次 SDK 重试 |
| `OMNISTORE_SDK_CONNECTIONS_PER_OSD` | 不设置时使用 SDK 默认值 4；显式值 1–64，同时作用于流量与恢复验证 |

默认 Immutable 流量使用小 payload，但本地 Blob 分配仍有粒度开销；
降低 interval 或延长运行时间时，应同步规划容量。不要用填满 Docker Desktop
整体磁盘的方式测试 ENOSPC。

## 结果与边界

主要结果为 `history.jsonl`、`workload.log`、`validate.log`、
`summary.txt` 以及公共编排器收集的状态、日志和指标。

这是受控单故障 smoke 测试，不是完整线性一致性、掉电持久性或生产可用性认证。
已有 Mutable 模型也不等于多客户端并发覆盖的线性一致性检查。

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

## 本轮验证记录

模型／验证器／历史记录单测、`go test -race ./...`、`go vet ./...`、容器内
Go 测试和 Shell 语法检查通过。这些模型测试也已接入 `make unit`。

真实短测使用 8 PG、3 副本、2 workers、20 秒流量、2 秒 PG 稳定窗口，
复用现有镜像与二进制，没有重新构建镜像。注意默认稳定窗口仍为 30 秒；
下列短测不是默认 90 秒流程全部通过的证明。

| 类型 | 结果 | 日志目录 |
| --- | --- | --- |
| Mutable | SIGKILL 后恢复，最终 Stat 返回 RetryLater，未通过 | `tests/results/20261005-234411-8075/` |
| Immutable | SIGKILL 后恢复，未知 Put 的原字节重试返回 RetryLater，未通过 | `tests/results/20261006-000252-10722/` |

以上尚不能定性为数据丢失，也没有证明完整恢复；没有放宽校验、增加 SDK 重试
或修改存储实现来掩盖结果。首次短测的验证阶段依赖下载失败已通过显式使用
挂载的 `/go/pkg/mod` 共享缓存修正。所有本轮临时集群及其数据卷已经清理。
