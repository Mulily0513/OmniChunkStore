# Ceph：RADOS、PG 与 BlueStore

适用范围：Ceph Reef 文档 [C1]–[C4]；SeaStore 使用独立开发文档 [C5]。Ceph 是开源项目，不能等同于某一家云厂商内部底座。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | Ceph RADOS，面向对象的分布式存储底座 [C1] [C2]。 |
| 2. 抽象 | pool → RADOS object → placement group（PG）→ OSD；对象与 PG 不是相同粒度 [C1]。 |
| 3. 单元 | object 为变长；文档指出巨大对象可能导致不均衡，不将某个应用推荐大小等同于硬上限 [C1] [C3]。 |
| 4. 写语义 | RADOS API 有对象写、部分写、append 等；replicated 和 EC pool 的操作支持不同 [C4] [C7]。 |
| 5. Placement | 对象映射到 PG；CRUSH 基于 map 和规则计算 PG 所对应的 OSD 集合与故障域 [C1] [C2]。 |
| 6. 位置元数据 | 客户端可依据 cluster map、PG 与 CRUSH 计算 OSD，不能简化成每个对象都需中心服务逐次查询物理位置 [C1] [C2]。本地对象/extent 元数据仍然存在。 |
| 7. Durability | pool 配置复制或 EC；参数、min_size、故障域决定容错，不是所有 pool 都自动同一种策略 [C4]。 |
| 8. Consistency | 数据写由 PG primary 与 acting replicas 协作；MON 的集群图共识与 PG 数据副本协议是不同层，不能直接称每次对象写都走 Raft [C6]。 |
| 9. LocalStore | 常规 OSD 的 BlueStore 直接管理块设备，使用 RocksDB 保存内部元数据，可单独配置 DB/WAL 设备 [C3]。 |
| 10. Network | 常规集群有客户端和 OSD 网络；所核资料不足以证明每个 Ceph 版本/配置默认走 RDMA。 |
| 11. GC | BlueStore 负责本地空间管理及 metadata compaction；恢复、backfill、scrub 由对应机制处理。具体实现以版本和配置为准 [C3] [C6]。 |
| 12. 上层 | RGW、RBD、CephFS 分别在 RADOS 上提供对象、块、文件相关能力 [C6]。 |
| 13. 覆盖写 | replicated pool 支持对象部分写；Reef EC pool 默认支持 full write/append，部分覆盖需要 allow_ec_overwrites 且依赖受支持的后端 [C4]。 |
| 14. namespace | RADOS pool/object namespace；CephFS 文件目录由 MDS 层管理，RGW bucket/object 命名空间由 RGW 处理 [C6]。 |
| 15. 借鉴 | 比较 object→PG 管理成本；分开 pool policy 与 placement 算法；明确 replicated / EC 的 API 差异。 |
| 16. 原始资料 | [C1]–[C6] Ceph 文档；其中 [C5] 是 SeaStore 开发文档。 |

## 重要区分

PG 是对象到 OSD 映射与维护的聚合单位；这减少了逐对象维护分布式 placement 的工作，但 PG 数、对象大小分布和 OSD 数共同影响负载均衡 [C1]。

BlueStore 是常规 OSD 的本地存储实现。SeaStore 面向 Crimson / Seastar 的新设计与文档，不能把其特性、成熟度直接套到传统 BlueStore 部署上 [C3] [C5]。

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 测量 PG 粒度管理的元数据、故障恢复和热点权衡，再与逐 chunk 放置做比较。
2. 明确 pool mode、复制/EC policy、可用操作与失败时的最小确认数之间的约束。
3. 将 distributed replication 的状态机与 LocalStore 的原子提交、WAL、checksum 分开验证。

## 一手资料

- [C1] Ceph Reef，Placement Groups。
- [C2] Ceph Reef，CRUSH Maps。
- [C3] Ceph Reef，BlueStore Configuration Reference。
- [C4] Ceph Reef，Erasure Code：包含 EC 覆盖写条件。
- [C5] Ceph 开发文档，SeaStore；其开发版本属性需单独核对。
- [C6] Ceph Reef，Architecture / RADOS 上层组件和 PG。
- [C7] Ceph Reef，librados C API，对象写入与 append。

[C1]: https://docs.ceph.com/en/reef/rados/operations/placement-groups/
[C2]: https://docs.ceph.com/en/reef/rados/operations/crush-map/
[C3]: https://docs.ceph.com/en/reef/rados/configuration/bluestore-config-ref/
[C4]: https://docs.ceph.com/en/reef/rados/operations/erasure-code/
[C5]: https://docs.ceph.com/en/latest/dev/crimson/seastore/
[C6]: https://docs.ceph.com/en/reef/architecture/
[C7]: https://docs.ceph.com/en/reef/rados/api/librados/
