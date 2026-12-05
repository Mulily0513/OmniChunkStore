# AWS Aurora：数据库专用分布式存储

适用范围：SIGMOD'17 Aurora 论文 [R1]，其中容量、quorum 和架构数字是论文时间点的设计/示例，不作为所有后续版本的普遍承诺。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | Amazon Aurora 的数据库计算层和分布式存储服务 [R1]。 |
| 2. 抽象 | database volume 划分为 segments；每段对应跨 AZ 的 protection group，存储节点消费数据库 redo log [R1] §2–3。 |
| 3. 单元 | 论文当时描述 10 GB segment、六副本、三个 AZ；是 2017 设计数字，不能直接推广当前所有部署 [R1] §2。 |
| 4. 写语义 | 数据库侧发送 redo log records；存储侧持久化、重放并形成数据库页版本 [R1] §3。 |
| 5. Placement | 每个 protection group 跨三个 AZ 放置六个 segment 副本，论文示例每 AZ 两个 [R1] §2。 |
| 6. 位置元数据 | volume→segment→protection group 映射存在；使用哪种 metadata DB 及当前具体选点算法未完整披露 [R1]。 |
| 7. Durability | 2017 设计六份副本，写确认取 4/6 quorum；这是论文限定场景 [R1] §2–3。 |
| 8. Consistency | 对 redo log 使用 quorum 与有序日志处理；不能把 4/6 数值直接等同 Raft 或泛化成 S3/EBS 的提交协议 [R1]。 |
| 9. LocalStore | 存储节点组织 redo 和数据库页并处理恢复；具体当前磁盘引擎未完整披露 [R1]。 |
| 10. Network | 数据库计算与存储之间传 redo log；网络协议、RDMA 使用情况未由论文给出通用结论 [R1]。 |
| 11. GC | 存储节点可在后台回收旧 page versions，并按前后台负载调度 [R1] §3。 |
| 12. 上层 | Aurora 关系数据库；不证明它是 AWS 通用对象/文件存储的公共底座 [R1]。 |
| 13. 覆盖写 | 数据库页的逻辑更新以 redo log 下发，再由存储侧应用到 page 版本 [R1] §3。 |
| 14. namespace | 以数据库 volume、segment、page / log 序列为单位；文件目录或 S3 bucket namespace 不属于论文抽象。 |
| 15. 借鉴 | 将计算和持久化职责分层；针对具体语义设计 quorum；把后台页版本回收与前台流量协同。 |
| 16. 原始资料 | [R1] SIGMOD'17 论文，Amazon Science 论文入口 [R2]。 |

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 针对确定的上层语义，才讨论把哪些日志计算从客户端移到存储节点。
2. 引用 quorum 数字时同时说明数据单位、故障域、读写交集与失败模型。
3. 数据库专用 redo 设计可以提供思路，但不能直接替代通用对象存储的版本和 API 语义。

## 一手资料

- [R1] Verbitski 等，*Amazon Aurora: Design Considerations for High Throughput Cloud-Native Relational Databases*，SIGMOD 2017，§2–3。
- [R2] Amazon Science 论文介绍。

[R1]: https://cdn.amazon.science/dc/2b/4ef2b89649f9a393d37d3e042f4e/amazon-aurora-design-considerations-for-high-throughput-cloud-native-relational-databases.pdf
[R2]: https://www.amazon.science/publications/amazon-aurora-design-considerations-for-high-throughput-cloud-native-relational-databases
