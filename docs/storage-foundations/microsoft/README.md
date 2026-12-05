# Microsoft：Windows Azure Storage Stream Layer

适用范围：SOSP'11 描述的 Windows Azure Storage（WAS）架构 [W1]。它是可靠的历史设计实例，不代表今天所有 Azure 产品均使用完全相同的内部实现。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | Microsoft，2011 年的 WAS；Frontend、Partition、Stream 三层 [W1] §3。 |
| 2. 抽象 | Stream 是有序 extent 列表，extent 又包含 append block；Stream Layer 对上层对象语义不敏感 [W1] §3–4。 |
| 3. 单元 | extent 大小可不同，可提前 seal，也可增长；论文没有给出普适固定大小 [W1] §4.2。 |
| 4. 写语义 | Stream 只 append；仅最后一个 extent 可追加，封口后的 extent 不可再追加。支持原子单 block / multi-block append [W1] §4.2。 |
| 5. Placement | Stream Manager 选择跨故障域的 Extent Node 并记录副本；数据读写可直达 EN [W1] §4.1–4.3。 |
| 6. 位置元数据 | Stream Manager 管 stream→extent 和 extent→副本集合；不逐个追踪 block append [W1] §4.1。 |
| 7. Durability | Intra-stamp extent 复制；封口且冷的数据可按策略 EC；另有 geo replication，地域一致性与同 stamp 一致性要分开 [W1] §3、4.4。 |
| 8. Consistency | Stream Manager 采用 Paxos 管理元数据；extent 数据采用 primary/secondary 副本与有序提交，不能说每次 append 运行一次 Paxos [W1] §4.1、4.3。 |
| 9. LocalStore | 2011 EN 把每个 extent 保存为文件，内部维护数据块、checksum 和 extent offset 索引 [W1] §4.1；不要当作现今 Azure 全局实现。 |
| 10. Network | client/Partition Server 可直达 EN；论文未在本次资料中提供所有路径的 RDMA 结论 [W1]。 |
| 11. GC | 不再被 stream 引用的 extent 由 Stream Manager 垃圾回收，EN 释放空间 [W1] §4.1。 |
| 12. 上层 | 论文明确 Blob、Table、Queue；它不直接证明当今 VHD / EBS 类服务都使用同一个未变化的 stream 实现 [W1] §3。 |
| 13. 覆盖写 | 上层 Partition Layer 管理 Blob/Table 等语义，映射到只追加的 stream；各 API 的覆盖实现需在其具体路径上判断 [W1] §3、5。 |
| 14. namespace | 对外 global namespace / partition 由前端与 Partition Layer 管理；Stream Layer 自身也有内部 stream namespace [W1] §2–4。 |
| 15. 借鉴 | 固定封口点与尾部写规则；分离 extent 位置与 namespace；分别说明控制面共识和数据副本确认。 |
| 16. 原始资料 | [W1] SOSP'11 论文与 [W2] Microsoft 官方介绍。 |

## 写入与封口

客户端在缓存已有 extent 位置后可直接与对应 EN 交互；遇到副本不可用，论文中的路径是向 Stream Manager 请求把旧 extent 封口到已提交长度，再分配新的 extent [W1] §4.2–4.3。这个例子把**可追加尾部、已提交边界、故障后 fencing/封口**放在同一个协议里。

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 为 append 定义成功、部分失败、超时重试和 seal 的精确状态机。
2. 不必让 metadata service 逐条追踪每次数据追加，但需要说明它在何时参与分配和故障恢复。
3. 区分同副本组写入、跨区域复制与上层事务各自的可见性及确认边界。

## 一手资料

- [W1] Calder 等，*Windows Azure Storage: A Highly Available Cloud Storage Service with Strong Consistency*，SOSP 2011，§3–5。
- [W2] Microsoft Azure 官方论文介绍，2011。

[W1]: https://sigops.org/s/conferences/sosp/2011/current/2011-Cascais/printable/11-calder.pdf
[W2]: https://azure.microsoft.com/en-us/blog/sosp-paper-windows-azure-storage-a-highly-available-cloud-storage-service-with-strong-consistency/
