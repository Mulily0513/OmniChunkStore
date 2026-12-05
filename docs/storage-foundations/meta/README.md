# Meta：Tectonic 与 BLOB 存储

适用范围：FAST'21 论文描述当时的 Tectonic 文件系统 [M1]；2026 年官方文章描述之后的 BLOB / AI 读取架构 [M2]。不要把两个时间点细节无条件混用。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | Meta，Tectonic；2026 年用于 object / file / block-device API 的底层存储层 [M1] [M2]。 |
| 2. 抽象 | 2021：file → logical block → chunk；Chunk Store 是扁平的 chunk 存储 [M1] §3.2。 |
| 3. 单元 | 一个 block 由多个 chunk 组成；论文给出 72 MB RS block 实验例子，不能当作全系统固定或最大值 [M1] §3.2、图 3。 |
| 4. 写语义 | 2021 文件 API append-only，单文件单写者；block/file 可 seal。Chunk Store 提供 get/put/append/delete，不能把文件接口规则误写成所有底层操作的规则 [M1] §3.2–3.4。 |
| 5. Placement | block 的 chunk 放入不同故障域；客户侧编排并行数据请求，后台负责 repair/rebalance [M1] §3.2、3.5。具体算法不应写成 CRUSH。 |
| 6. 位置元数据 | Name / File / Block 元数据逻辑分层并按 key 分片；Block layer 跟踪 block 到存储位置的映射 [M1] §3.3。 |
| 7. Durability | 按 block 可选副本或 Reed–Solomon EC；2021 文件接口写入和修复路径具体按工作负载配置 [M1] §3.2、§5。 |
| 8. Consistency | 单写者 token 约束文件写入；ZippyDB 元数据 shard 使用 Paxos，不能推论每个数据 chunk 的写入都经过 Paxos [M1] §3.3–3.4。 |
| 9. LocalStore | 2021 论文中的 chunk 在存储节点上以 XFS 文件保存，SSD 用于元数据和热 chunk 缓存 [M1] §3.2；不能推断 2026 所有介质布局相同。 |
| 10. Network | 客户端协调 metadata 和 storage RPC；此两份材料不足以确定所有 Tectonic 数据通道的 TCP/RDMA 与 offload [M1] [M2]。 |
| 11. GC | 背景 GC 清理跨元数据层的遗留状态；另有修复与重平衡 [M1] §3.5。 |
| 12. 上层 | 2026 官方描述 object、file、block-device，AI 数据加载和 BLOB 层 [M2]；2021 论文强调多租户文件系统 [M1]。 |
| 13. 覆盖写 | 2021 append-only 文件接口之外的覆写语义由相应上层设计处理；本材料不证明所有上层使用同一映射实现 [M1] §3.4。 |
| 14. namespace | 2021 Name / File / Block 层；2026 BLOB 项目描述 ZippyDB 上统一扁平 schema [M1] §3.3；[M2] Rebuilding the Foundation。 |
| 15. 借鉴 | 保持块持久化与上层 namespace 分离；单写者 fencing；将位置查询和数据直读分别设计。见下文。 |
| 16. 原始资料 | [M1] FAST'21 论文；[M2] 2026 Meta Engineering。 |

## 写入、读取与元数据

2021 论文将 block 看作可选 durability 的逻辑字节序列；chunk 是承载副本或 EC 分片的物理存储单位。元数据中的位置可随 repair/rebalance 变化，因此 seal 可固定内容，并不意味着所有位置永不变化 [M1] §3.2–3.5。

2026 文章描述 BLOB read plan：API 查元数据后把 block ID、offset、size 等计划返回客户端，客户端直接从 Tectonic 读取；这是该 BLOB 路径的设计，不能推广成所有 Tectonic 读写路径 [M2]。

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 明确 chunk 的业务可见性、持久化策略和落盘片段三种粒度，允许性能与耐久策略独立变化。
2. 如果设计 append + seal，明确 writer token / epoch、故障后封口点，以及内容稳定和位置可变的缓存规则。
3. 先定义查询位置与数据流的边界；比较集中路由、客户端直连和代理，而不预设最优方案。

## 一手资料

- [M1] Pan 等，*Facebook's Tectonic Filesystem: Efficiency from Exascale*，FAST 2021，尤其 §3–5、图 2–3。
- [M2] Meta Engineering，*Meta's AI Storage Blueprint at Scale*，2026-07-01，Storage Architecture Overview / Rebuilding the Foundation。

[M1]: https://www.usenix.org/system/files/fast21-pan.pdf
[M2]: https://engineering.fb.com/2026/07/01/data-infrastructure/metas-ai-storage-blueprint-at-scale/
