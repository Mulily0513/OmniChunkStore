# AWS S3：ShardStore 存储节点

适用范围：SOSP'21 ShardStore 论文 [S1]；这是当时逐步部署的 S3 storage-node 实现，论文重点是本地 crash consistency 和形式化验证。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | AWS S3 的 ShardStore key-value storage node [S1] §2。 |
| 2. 抽象 | 节点存对象数据的 shard；内部 shard ID 映射到 chunk 列表，chunk 存于 extent [S1] §2、图 1。 |
| 3. 单元 | extent 是磁盘连续区域；具体 extent、chunk 典型大小和上限未在本次核对章节公开 [S1]。 |
| 4. 写语义 | 每个节点内部 extent 顺序追加、通过 reset 重新利用；不能把该约束等同 S3 对象 API 只能 append [S1] §2。 |
| 5. Placement | 节点内把 shard 数据散布到 extents；S3 control plane 负责跨节点副本。集群级选择算法未在此论文完整披露 [S1]。 |
| 6. 位置元数据 | 本地 LSM-tree 映射 shard ID 到 chunk 列表；S3 全局 object→节点位置数据库/粒度未披露 [S1] §2。 |
| 7. Durability | 论文说明 control plane 跨节点复制 shard；不能据此断言所有 S3 storage class 都只有副本而没有 EC [S1] §2。 |
| 8. Consistency | 论文分析节点本地 soft-updates 与 crash consistency，并验证部分并发正确性属性；不能把它等同完整 S3 全局一致性协议 [S1]。 |
| 9. LocalStore | append-only extent、LSM-tree、chunk 与软更新恢复协议 [S1] §2–3。 |
| 10. Network | 节点之间的所有 RPC/TCP/RDMA 路径在该论文未完整披露。 |
| 11. GC | chunk reclamation 迁移仍有效的 chunks，释放无引用空间；涉及 extent reset 与 LSM flush 的安全顺序 [S1] 图 1、§2。 |
| 12. 上层 | S3 object storage；论文仅证明此节点用于 S3，未证明 EBS/EFS/Aurora 使用同一实现 [S1]。 |
| 13. 覆盖写 | S3 服务允许对象更新语义；本论文着重节点内部按 extent 追加与索引更新，不完整披露服务端所有覆盖事务 [S1]。 |
| 14. namespace | S3 bucket/object namespace 属于服务层；ShardStore 论文描述的是节点 shard ID 与本地存储 [S1]。 |
| 15. 借鉴 | 跨层区分 object/shard/chunk；验证 GC 与 crash 恢复；不要从本地 append 推导全局不可变。 |
| 16. 原始资料 | [S1] 论文作者原始 PDF；[S2] Amazon Science 论文页。 |

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 借鉴 shard→chunk→extent 的显式关系，在版本更新和空间迁移时追踪引用。
2. 故障注入应覆盖回收迁移、索引持久化、extent reset 的每个崩溃窗口。
3. 对有状态节点的并发和持久化不变量建立小型模型，再对照实现测试。

## 一手资料

- [S1] Bornholt 等，*Using Lightweight Formal Methods to Validate a Key-Value Storage Node in Amazon S3*，SOSP 2021，§2–3、图 1。作者公开 PDF。
- [S2] Amazon Science 论文介绍。

[S1]: https://jamesbornholt.com/papers/shardstore-sosp21.pdf
[S2]: https://www.amazon.science/publications/using-lightweight-formal-methods-to-validate-a-key-value-storage-node-in-amazon-s3
