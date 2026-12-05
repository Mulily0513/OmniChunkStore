# Baidu：Aries、MetaDB 与 PFS L3

适用范围：百度官方 2026 架构文章 [D1] [D2]，以及 2026-10-23 的 MetaDB 预印本 [D3]。PFS L3 的 I/O 阈值是其具体路径，不代表所有 Aries 上层都采用同样规则。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | Baidu：数据底座 Aries、元数据底座 MetaDB；PFS L3 是基于它们组合出的并行文件服务 [D1] [D2]。 |
| 2. 抽象 | Aries 有 Blob Model 与 Stream Model；PFS L3 增加 BlockServer 三副本引擎及地址映射 [D2] 架构。 |
| 3. 单元 | PFS 的文件按 offset 分 block、映射到 Block Replica Group（BRG）；2022 网盘实例默认按 4 MB 切片，但这是当时 PCS 的策略，不是 Aries 通用最大值 [D2] [D4]。 |
| 4. 写语义 | 资料将 PFS L3 的 Aries EC 路径描述为 append-only；随机覆盖由上层 BlockServer/映射适配 [D2]。 |
| 5. Placement | PFS Block 按 hash 分散到 BRG；Aries 每个 blob 的完整节点选取算法在所核资料中未公开 [D2]。 |
| 6. 位置元数据 | MetaDB 管文件/对象等 namespace；BlockServer 适配层维护逻辑地址→最新数据映射；不能推断每个 chunk 的物理位置都由 MetaDB 直接保存 [D1] [D2]。 |
| 7. Durability | Aries 支持在线 EC；PFS L3 结合 BlockServer 三副本；不同大小 I/O 可走不同路径 [D2]。 |
| 8. Consistency | MetaDB 论文描述三节点 Raft group 和事务；PFS L3 文章描述大 I/O 写 Aries 后记录 Raft log、小 I/O 三副本 quorum。不要把 MetaDB 的 Raft 与所有 Aries data write 画成同一协议 [D2] [D3] §3.2。 |
| 9. LocalStore | MetaDB 预印本描述 in-memory MVCC + 每盘 RocksDB，Raft log 承担持久化日志职责；Aries 本地布局未完整披露 [D3] §3.2。 |
| 10. Network | PFS L3 文章称 Aries 使用用户态存储底座；这些资料未完整说明每条路径的 TCP/RDMA 或设备 offload [D2]。 |
| 11. GC | PFS 小 I/O 后台 compaction 聚合后写 Aries；MetaDB 研究关注版本聚合和局部 compaction [D2] [D3]。 |
| 12. 上层 | 官方图列 BOS、CFS、PFS L3、CDS、AFS 等以不同组合复用组件；不能由此断言每个产品每条路径完全相同 [D1] [D2]。 |
| 13. 覆盖写 | PFS BlockServer 在 append-only EC 数据之上实现随机写，维护逻辑 offset 到最新数据的映射 [D1] [D2]。 |
| 14. namespace | MetaDB 提供数据库底座，适配层提供平坦、POSIX 层级及 HDFS 层级 namespace [D1] [D2]。 |
| 15. 借鉴 | 分离数据和元数据底座；定义小写缓冲到 EC 的转换协议；不要混淆 BlockServer Raft 与 metadata Raft。 |
| 16. 原始资料 | [D1] [D2] 官方技术文章；[D3] 论文预印本；[D4] 2022 网盘数据面。 |

## PFS L3 的两条写路径

[D2] 描述：大于或等于 512 KB 的写入直接写 Aries 在线 EC，返回 Blob ID 后再写 Raft log；小于 512 KB 的写入先进入三副本并通过 quorum 确认，再在后台聚合写入 Aries。逻辑映射、失效数据回收、Raft 可见性与 blob 写入的顺序共同决定一致性。

MetaDB 论文则讨论另一条问题：目录树感知分片、语义感知处理，以及元数据本地引擎的 MVCC/compaction [D3]。这是 metadata 底座，不应直接当成 Aries 用户数据引擎。

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 在 pool、namespace 和客户端可见接口之间明确责任：谁负责事务，谁持有逻辑到物理的映射？
2. 小写副本层与大写 EC 层可以分别优化，但必须证明写入、日志提交、映射切换、回收各步骤在 crash 后的状态。
3. 阈值、副本数和 EC 参数应来自 workload/硬件实验，不能照抄 PFS 的 512 KB。

## 一手资料

- [D1] 百度智能云，沧海存储技术架构，2026：MetaDB、Aries 和适配层。
- [D2] 百度智能云，PFS L3 技术架构，2026：写路径与引擎分工。
- [D3] Ren 等，*MetaDB: Putting File-System Structure Back into Distributed Databases*，预印本 2026-10-23，§3.2；[PDF](https://arxiv.org/pdf/2610.32247)。
- [D4] 百度智能云，百度网盘数据面架构，2022：当时 PCS 切片与 Aries。

[D1]: https://cloud.baidu.com/article/9067458
[D2]: https://cloud.baidu.com/article/8575946
[D3]: https://arxiv.org/abs/2610.32247
[D4]: https://cloud.baidu.com/news/news_94e35bb9-a1a9-4c54-b62d-809f38bd5951
