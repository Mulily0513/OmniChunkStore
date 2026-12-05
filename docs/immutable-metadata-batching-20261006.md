# Immutable 初始元数据合并（2026-10-06）

## 测量依据

先在普通对象写入的 pooled-blob 路径补充 `write:initial_metadata_sync`
指标，不改变行为。真实 8 PG、3 副本 JuiceFS bench 的 run-id 为
`20261006-093853-16133`。三个 OSD 均为 4259 次 pool hit，没有 pool miss。
按三个 OSD 的 sum/count 加权：首次元数据同步平均约 1.216 ms，
`immutable_prepare:data_write` 平均约 2.910 ms，前者约占后者 41.8%。
这是包含关系，不能把两项相加成请求总耗时；不是 P99。

## 改动与持久化约束

复用 SPDK BlobStore 的 xattr dirty-state 和 `spdk_blob_sync_md()`，不新增
WAL、不引入新复制协议。新增 localstore 的 `write_unpublished()`，仅由
Immutable PREPARE 调用。预分配 blob 的 name、PG、shard 和 size 先在内存
绑定，不再单独同步一次；之后与 PREPARED 记录一同同步。
没有预分配 blob 时，仍走普通 create/open/write 路径。

顺序不变：

```
写数据 → data Flush 完成
       → PREPARED 与 name/size 一起 sync_md → record Flush 完成
       → 三副本 PREPARE 确认
       → 三副本 PUBLISHED sync_md/Flush 完成 → 成功 ACK
```

内存里的 logical_size 不是可见性和 ACK 的依据：PG 仍只暴露 PUBLISHED
记录，未完成对象不能被当成完整 Chunk 读取。摘要校验、冲突拒绝、ID 不
复用、删除前持久化 tombstone、回收 payload 的顺序均保留。
所有既有逻辑 Flush 仍等待真实设备同步结果，失败不能改成成功。

同时修正 xattr setter 的错误传播：任一 `spdk_blob_set_xattr()` 失败即
返回错误，且最后才把 pooled blob 的 type 从 FREE 改成 OBJECT，避免
内存分配失败后留下缺少名字/放置信息的 OBJECT。普通 Mutable 写入只改变
此错误处理，不改变成功路径的初始元数据同步。

## 定向验证

- 增量编译通过；`test_object_xattr`、`test_immutable`、
  `test_flush_batcher` 通过，不等于完整 `make unit`。
- xattr 单测逐一注入五个字段 setter 的 ENOMEM，检查错误传播、FREE 类型
  保留、部分失败后的重试、包含 NUL 的名字。使用仅该单测的 SPDK stub，
  不替换生产 SPDK；它不证明物理持久化。
- `20261006-095529-19903`：真实集群 SDK 检查通过。pool 1 为 Mutable
  1 PG，pool 2 为 Immutable 2 PG，均三副本。包含普通 Mutable 读写，
  Immutable 幂等/冲突/并发同 ID/空值/4 MiB/范围读取/删除语义，缺少所需
  Follower 时禁止 Put 成功，以及三 OSD 全部 SIGKILL 后原卷恢复。
  已确认数据和 tombstone 保留，未确认 Put 以原内容重试通过。
- `20261006-094604-17910`、`20261006-095139-18972` 两次早期检查失败：
  基础读写通过，但故障后的 Primary 探测只有很短的重试窗口，在一次失败
  复制后的连接重试期间返回不可用。第二次记录了 PG map，确认杀的是
  Follower。增加有界 30 秒探测后必须收到真实 NotFound 响应才继续，
  不能靠 Monitor 或数据面不可达让缺副本测试空通过。成功轮仍出现短暂
  不可用日志，此可用性/重连延迟不是已修复的后端性能问题。

以上不覆盖 VM 断电、磁盘损坏/写满和全部故障矩阵，也不是最终全量
集成测试。不能宣称所有恢复语义已被证明。

## 受控性能验证

A 为仅增加初始元数据阶段指标的旧行为，B 为上述合并实现。
冻结二进制交替 B/A/B/A/B/A，每轮全新临时集群，清理完才启动下一轮。
只复用已有镜像和构建缓存，不执行镜像构建或拉取。

- A SHA-256：`e3965a6a8df96b623b2d572faf5388a10757655bb338a508e97ffb3d8036a960`
- B SHA-256：`828e9ebca6e46bed9e6d2205b6ae248bd436898335e6539bf385f464c38f9667`

与已有基线相同：3 MON、3 OSD、Redis、JuiceFS 客户端，8 PG、3 副本，
4 threads，每线程 256 MiB 大文件、1000 个 128 KiB 小文件，bench block
1 MiB、format block 4 MiB，compression none、cache-size 0。
每 OSD 24 GiB 稀疏文件，不是冷读；用户背景服务未停止，宿主机噪声仍在。

六轮均通过，有 `juicefs-bench.success` 与 `[test] all suites passed`。
以下取三轮逐项中位数，不是 P99；变化为 B/A - 1。

| 项目 | A 独立初始同步 | B 合并到 PREPARED | 变化 |
| --- | ---: | ---: | ---: |
| 大文件写 MiB/s | 368 | 431.95 | +17.4% |
| 大文件读 MiB/s | 1694.42 | 1519.32 | -10.3% |
| 小文件写 files/s | 527.8 | 515.2 | -2.4% |
| 小文件读 files/s | 2557.7 | 2546.5 | -0.4% |
| Stat files/s | 18458.7 | 20188.3 | +9.4% |
| FUSE ms/op | 0.52 | 0.52 | +0.0% |
| Update meta ms/op | 0.48 | 0.47 | -2.1% |
| Put object ms/op | 16.82 | 15.59 | -7.3% |
| Get object ms/op | 2.87 | 3.11 | +8.4% |
| Delete object ms/op | 1.26 | 1.04 | -17.5% |

大文件写三对中两对改善，Put 两对改善；小文件写两对反而下降。
只能说本轮降低了目标阶段成本并改善大文件写/Put 的样本中位数，不能
宣称小文件写已优化、读取无回退、所有指标稳定改善或全面超过 RADOS。
读取路径没有被此改动直接修改，但样本下降仍保留，不以噪声为由删除。

| 组 | A run-id | B run-id |
| --- | --- | --- |
| 1 | 20261006-095901-21865 | 20261006-095740-20899 |
| 2 | 20261006-100145-24137 | 20261006-100024-23175 |
| 3 | 20261006-100430-26044 | 20261006-100306-25058 |

| 项目 | A 三轮 | B 三轮 |
| --- | --- | --- |
| 大文件写 MiB/s | 378.49 / 361.54 / 368 | 355.95 / 431.95 / 461.52 |
| 大文件读 MiB/s | 1694.42 / 1770.14 / 1300.68 | 1519.32 / 1487.89 / 1957.89 |
| 小文件写 files/s | 486 / 527.8 / 546.1 | 545.9 / 470.6 / 515.2 |
| 小文件读 files/s | 1913.9 / 2557.7 / 2559.8 | 2588.5 / 2546.5 / 2502.1 |
| Stat files/s | 18458.7 / 17899.9 / 19837.7 | 22436.7 / 20188.3 / 19615.7 |
| FUSE ms/op | 0.55 / 0.52 / 0.52 | 0.52 / 0.54 / 0.5 |
| Update meta ms/op | 0.48 / 0.48 / 0.47 | 0.49 / 0.47 / 0.47 |
| Put object ms/op | 16.82 / 17.01 / 16.82 | 17.03 / 15.59 / 14.43 |
| Get object ms/op | 2.84 / 2.87 / 3.58 | 3.11 / 3.25 / 2.39 |
| Delete object ms/op | 1.03 / 1.38 / 1.26 | 1.2 / 1.04 / 1.03 |

每轮 Put 4256、Get 4260、Delete 4256 operations；Cache 全为 0 operations，
未测试，不是缓存性能一样。

## 阶段验证

每轮先将三个 OSD 的 sum/count 汇总求加权均值，再取三轮中位数，单位 ms。

| 阶段 | A | B |
| --- | ---: | ---: |
| immutable_prepare:data_write | 2.462 | 1.766 |
| write:backend_io | 1.442 | 1.759 |
| immutable_prepare:data_flush | 2.803 | 2.570 |
| read:backend_io | 0.974 | 0.859 |
| immutable_publish:record_sync | 0.166 | 0.167 |
| write:metadata_staged | 0.000 | 0.001 |
| storage:durable_flush | 0.916 | 0.887 |
| storage:device_flush | 0.423 | 0.430 |
| immutable_remove:record_sync | 0.149 | 0.121 |
| immutable_prepare:record_sync | 0.186 | 0.202 |
| immutable_prepare:record_flush | 0.827 | 0.882 |
| write:initial_metadata_sync | 1.020 | 0.000 |

`data_write` 平均阶段耗时中位数从 2.462 ms 降至 1.766 ms，下降约 28.3%。
独立 `initial_metadata_sync` 从约 1.020 ms 变成无调用；B 的
`metadata_staged` 仅约 0.000633 ms（内存操作，不是持久化）。
PREPARED `record_sync` 增加约 0.016 ms，不是把原来约 1 ms 全部移到这里。
数据 flush 仍约 2.570 ms，是下一步值得继续观测的成本；不能简单与并行
副本耗时相加。每一轮三个 OSD 合计 `durable_flush` 都为 63900 次，逻辑
持久化屏障未减少。物理 device_flush 可合并，计数不需要与逻辑计数相等。

源码对应的 B 二进制已恢复，再进行后续检查。

## 后续正确性检查（10 月 8 日补充）

随后高频 12 GiB 持续写/SIGKILL 轮 `20261006-100958-28677` 因 ENOSPC 后
fresh ID 被误报 ErrDeleted 而失败，不能把本页健康 benchmark 通过当作
恢复验证全部通过。副本准入拒绝与 per-Chunk 墓碑共用 -ESTALE 是根因；
已改为准入失败返回 -EAGAIN，保留冻结与真正墓碑语义。
修正后 8 PG SIGKILL、断网和独立真实容量耗尽/全部 OSD 崩溃检查通过。
准确的版本、操作数、执行入口及限制见
[容量拒绝记录](immutable-capacity-rejection-20261008.md)。本页 A/B 性能表
仍只描述原来实际测量的 B 版本，不能冒充此后 C 版本新测量。
