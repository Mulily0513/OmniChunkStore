# Immutable 容量拒绝与恢复验证

> 历史记录：本文的 Primary 准入及测试项不适用于当前 [Immutable V1](architecture/immutable-replication.md)。

## 发现与根因

元数据合并候选版本的 90 秒持续写/SIGKILL 测试
`20261006-100958-28677` 失败：全新 ID
`robustness/immutable-001-00000000000000004022` 被返回 `ErrDeleted`。
同 ID 的历史只有首次 Put，没有先前 Delete。OSD 日志同时出现真实
`ENOSPC (-28)`。每个 tiny 对象占用 4 MiB 分配单位；OSD 的 12 GiB
逻辑设备容量耗尽，不是宿主机磁盘被写满。该轮没有完成恢复后历史校验，
不能作为恢复成功或没有数据丢失的证明。

本地准备阶段错误会冻结 PG，以保护可能已经写入的部分状态。原
`pg::replica()` 把 frozen、旧 epoch、错误 Primary 都返回 `-ESTALE`；
SDK 将该值解释为永久 Chunk 墓碑，导致把副本/放置不可用误报为 ID 已删除。
这些守卫在本轮元数据优化前就存在；没有据此宣称元数据合并引入该错误。

## 修正边界

- 上述副本准入失败改为 `-EAGAIN`，SDK 暴露可重试 `ErrUnavailable`。
- 真正持久化的 per-Chunk 删除记录仍返回 `-ESTALE / ErrDeleted`。
- 仍冻结错误 PG；没有移除错误检查，没有在磁盘满时伪造成功。
- 没有修改三副本确认、数据/记录持久化顺序、完整 SHA-256 或墓碑恢复。
- 此修正是错误语义修复，不声称实现了满盘后的自动解除冻结/容量扩展。

修正后的 C 二进制 SHA-256：
`9c3397be9b79d1ed52fcc20976281ae516d28e055e46ffca014dc0c10b65bb17`。
它不是 10 月 6 日三轮 benchmark 测量的 B 二进制；不要混淆版本。

## 验证

`test_immutable` 覆盖健康准入、frozen、旧 epoch、错误 Primary、空配置；
后四者均必须为 `-EAGAIN`。同时执行 `test_object_xattr` 和
`test_flush_batcher`，三个针对性单元测试通过。不是全量 `make unit`。

| 真实集群场景 | run-id | 结果 |
| --- | --- | --- |
| 8 PG/3 副本，OSD1 SIGKILL，原卷恢复 | 20261006-101744-30069 | 通过，完整校验 14531 条历史 |
| 8 PG/3 副本，OSD1 断网 10 秒，原 IP 恢复 | 20261008-000016-71683 | 通过，完整校验 13387 条历史 |
| 1 PG/3 副本，各 OSD 1 GiB，真实 ENOSPC，全部 OSD SIGKILL/原卷恢复 | 20261008-000315-72720 | 通过，236 个 ACK Chunk 和墓碑保留 |

前两轮 90 秒负载、4 workers、interval=100ms，各 OSD 24 GiB，持续健康
窗口 30 秒。成功 Put 分别 6096/5626，包含相同内容幂等重试；不同 live
Chunk 成功读分别 3048/2813，成功 Delete 764/701。故障期 unknown 分别
47/32，不当作成功，也不丢弃；恢复校验继续处理这些不确定操作。
所有 mismatch 均为 0。更低频/更大设备是把故障恢复与 ENOSPC 分开测试，
不是宣称高频满盘负载已经恢复可用。

独立容量入口：

```sh
OMNISTORE_TEST_BUILD=0 OMNISTORE_TEST_BUILD_IMAGES=0 \
  tests/integration/omnistore/sdk/go/capacity.sh
```

`make integration-omnistore` 也会在原有集成场景完成并清理临时集群后，
顺序执行该容量场景。新增独立入口已真实运行；整个集成入口此轮没有
重新执行，最终性能优化完成后还需运行完整 integration。

容量测试必须同时出现真实 OSD ENOSPC 日志、至少 32 个成功 ACK，以及
连续 16 个全新 ID 被可重试拒绝（不能是 ErrDeleted）。后续全部 OSD
崩溃重启，只 Stat/Read 原 ACK 身份，逐个比对长度和原始 bytes；绝不
通过重试 Put 修复可能丢失的数据。还验证原墓碑不可读且仍禁止 ID 重用。
未知结果没有被当作 ACK。测试脚本复用共同 orchestrator，只有该临时
项目的容器、卷、网络会被清理。

以上是特定错误与进程/网络恢复的验证，不替代 VM 掉电、硬件故障、全量
integration 或非对称副本容量的完整故障矩阵。
