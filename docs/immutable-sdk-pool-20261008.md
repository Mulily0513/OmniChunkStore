# Immutable 客户端连接池诊断与对照（2026-10-08）

> 历史记录：本文的副本路由描述针对旧版本；当前契约见 [Immutable V1](architecture/immutable-replication.md)。

## 结论

SDK 的连接池等待确实可观，但扩大连接池只改善部分读取，不能视为全面提速。
**默认保持每 OSD 4 个连接**，新增 `Config.ConnectionsPerOSD`（1–64，0
使用默认值）用于受控实验。JuiceFS 适配层和恢复测试可通过
`OMNISTORE_SDK_CONNECTIONS_PER_OSD=16` 显式选择候选配置。

没有修改副本成员、全部副本持久化 ACK、数据 Flush、PREPARED/PUBLISHED
屏障、校验或 tombstone 语义，也没有修改 JuiceFS 通用核心代码。

与 RADOS 的三组交替对照仍见
[同日对比报告](juicefs-benchmark-comparison-20261008.md)。下面是独立的
4/16 连接实验，不将后续 Omni 样本与更早的 RADOS 样本拼成新排名。

## 真实 SDK 阶段指标

JuiceFS 适配层可选传入独立 Prometheus Registerer，由适配层启动并关闭
HTTP 端点；SDK 不启动 HTTP 服务、不注册全局指标。阶段按有界 operation
分类，使用微秒至秒级 Histogram 桶，没有 Chunk ID 等高基数标签。

`OMNISTORE_PERF_SDK_METRICS=1 make performance` 从真正的 FUSE worker
抓取前后指标，保存到 `tests/results/<run-id>/profiles/sdk-{before,after}.prom`。
抓取后必须包含实际 Put 和 Read 请求，诊断轮不计入基线。
挂载等待改为检查 `findmnt` 的 FUSE 类型，避免将 Docker 的普通挂载卷
误认为 JuiceFS 已就绪。首个诊断 `20261008-005145-88724` 因这个启动检查
问题失败，未执行有效 benchmark，已清理且不参与任何性能结论。

| 指标 | 4 连接诊断 | 16 连接诊断 |
| --- | ---: | ---: |
| run-id | 20261008-005443-89524 | 20261008-010232-90818 |
| Put 数量 | 4256 | 4256 |
| Read 数量 | 4260 | 4260 |
| Put data_rpc 平均 ms | 17.251 | 16.177 |
| Put pool_wait 平均 ms | 5.276 | 0.000313 |
| Put response_read 平均 ms | 11.594 | 15.595 |
| Read data_rpc 平均 ms | 2.474 | 2.539 |
| Read pool_wait 平均 ms | 0.814 | 0.003623 |
| Read response_read 平均 ms | 1.590 | 2.449 |

均值按相应指标 sum/count 计算；两轮前置 scrape 尚无请求样本，后置
scrape 均为成功请求，未观察到重试样本。这些混合阶段数据不是 P99。
16 连接消除了大部分客户端等待，但将压力推到下游，响应等待变长；
不得将减少的 pool_wait 直接当成端到端节省，也不能据此归因于 Raft。
本次 Pool 为 Immutable，不经过 Multi-Raft。

## 三组交替 A/B

固定现有 ChunkServer 二进制 SHA-256：
`f51d1964d83c418002679634fbc14bf324b296155b8267923770fc772f91709e`。
8 PG、3 副本；3 MON、3 OSD、Redis、JuiceFS；每 OSD 24 GiB 稀疏设备、
一个 Reactor。4 threads，每线程 256 MiB 大文件及 1000 个 128 KiB
小文件；bench block 1 MiB、format block 4 MiB、cache-size 0、无压缩。
SDK 诊断与 CPU profiling 均关闭，没有清空宿主页缓存。
每轮使用新卷，清理完成后才启动下一轮；没有拉取或构建镜像。

| 顺序 | 4 连接 run-id | 16 连接 run-id |
| --- | --- | --- |
| 1 | 20261008-010406-91912 | 20261008-010527-92910 |
| 2 | 20261008-010646-93837 | 20261008-010806-94684 |
| 3 | 20261008-010925-95581 | 20261008-011043-96444 |

六轮均完成 benchmark、生成成功标记且返回 `[test] all suites passed`。
吞吐越大越好，ms/op 越小越好；以下为三轮中位数，不是统计显著性认证。

| 项目 | 4 连接 | 16 连接 | 候选变化 |
| --- | ---: | ---: | --- |
| 大文件写 MiB/s | 437.96 | 407.64 | 吞吐下降 6.9% |
| 大文件读 MiB/s | 1501.37 | 1893.64 | 吞吐提高 26.1% |
| 小文件写 files/s | 547.6 | 536.0 | 吞吐下降 2.1% |
| 小文件读 files/s | 2538.4 | 2395.8 | 吞吐下降 5.6% |
| Stat files/s | 17669.4 | 18900.5 | 吞吐提高 7.0%，波动较大 |
| FUSE ms/op | 0.50 | 0.49 | 操作数略不同，诊断参考 |
| Update meta ms/op | 0.46 | 0.45 | 16043 次/轮，差异很小 |
| Put object ms/op | 14.38 | 15.43 | 延迟上升 7.3% |
| Get object ms/op | 3.36 | 2.58 | 延迟下降 23.2% |
| Delete object ms/op | 1.10 | 1.07 | 4256 次/轮，差异很小 |
| Cache 写/读 | 0 operations | 0 operations | 未测试 |

每轮 Put 4256、Get 4260 次。大文件写三组候选均低于对应基线，小文件读
也三组均下降，因此不以大文件读的提升覆盖其他项目的回退。

原始大文件写：4 连接 `458.27 / 429.28 / 437.96`，16 连接
`436.56 / 407.64 / 407.26`；大文件读分别为
`1636.90 / 1475.40 / 1501.37` 和 `1974.06 / 1893.64 / 1631.01`。
其余完整表、阶段指标与日志均在上述 `tests/results/<run-id>/`。

## 正确性与资源

容器内 Go SDK 全包 race 测试、JuiceFS OmniStore 适配层针对性 race
测试、恢复模型与历史记录全包 race 测试及 vet 通过。容量集成测试已
编译通过；这不代表全量 integration 已执行。

16 连接在独立临时集群中完成了以下针对性验证：

| 检查 | 结果 | run-id |
| --- | --- | --- |
| 真实 ENOSPC 后三 OSD SIGKILL、原卷重启 | ✅ 236 个 durable ACK 与墓碑逐个校验；16 个新 ID 安全拒绝且无 ErrDeleted | 20261008-011256-97519 |
| 单 OSD SIGKILL、原节点恢复 | ✅ 校验 6485 条历史；1356 次成功 Read，334 个删除墓碑，无 mismatch | 20261008-011357-97982 |
| 单 OSD 网络隔离 10 秒、原节点恢复 | ✅ 校验 6098 条历史；1274 次成功 Read，318 个删除墓碑，无 mismatch | 20261008-011637-98649 |

两次故障流量均为 8 PG、3 副本、32 workers、每步间隔 2 秒、90 秒运行，
恢复后要求 PG 连续健康 30 秒。流量与恢复验证日志均确认使用 16 连接。
分别记录 59/48 次未知 Put；验证器仅对这些未知结果用原 ID/原内容重试，
不以重写修复已经确认但丢失的数据。容量测试是 1 PG、每 OSD 1 GiB，
并保留实际 OSD ENOSPC 日志，不是填满宿主或 Docker 磁盘。

这些是受控进程/网络/容量检查，不是 VM 掉电、永久丢盘、成员变更或全量
integration 的证明。Immutable 仍使用固定 Primary，不能宣称自动选主已通过。

本轮诊断、六轮 A/B、测试客户端及三轮恢复集群均已清理，宿主可用约
103 GiB，BuildKit 缓存仍约 3.338 GB、镜像 33 个；只保留用户原有运行
容器，没有删除用户数据卷或共享依赖缓存。未提交 Git commit。

下一步优先分解 `response_read` 内的持久化等待、读取 I/O 和网络返回：
它包括下游处理与传输，不能仅凭这个 SDK 指标把全部延迟认定为某个
OSD 队列。继续通过观测验证收益，不削弱副本确认，也不盲目扩大连接数。
