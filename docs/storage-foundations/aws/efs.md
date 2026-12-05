# AWS EFS：公开文件服务能力与内部空白

适用范围：AWS EFS 产品文档 [F1] [F2]。本次未找到足以还原 EFS 数据节点和持久化底座的 AWS 一手架构论文；“未披露”仅代表本次核对范围。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | Amazon EFS，托管弹性文件服务 [F1]。 |
| 2. 抽象 | 用户侧共享文件系统与 NFS 访问接口 [F1]；内部 chunk / extent 抽象未公开。 |
| 3. 单元 | 内部分片、块与最大数据单元未在所核资料中披露；不可用服务 API 文件大小推断内部块大小。 |
| 4. 写语义 | 面向客户端提供文件操作；内部 append、seal、overwrite 表示方式未披露 [F1]。 |
| 5. Placement | Regional 与 One Zone 在 AZ 范围上有产品级差异；内部算法和单元未披露 [F2]。 |
| 6. 位置元数据 | metadata 引擎及逐单元位置记录方式未在所核资料中披露。 |
| 7. Durability | Regional 跨多个 AZ 冗余存储；One Zone 在单 AZ 范围内冗余 [F2]。副本/EC 内部参数未披露。 |
| 8. Consistency | 不能从 POSIX/NFS 产品能力推断内部 Raft、Paxos 或数据副本确认算法 [F1]。 |
| 9. LocalStore | 存储节点、本地文件系统或自研引擎未在本次资料中披露。 |
| 10. Network | 对外为 NFS 访问；内部协议和是否 RDMA 未在所核资料中披露 [F1]。 |
| 11. GC | 内部 GC / compaction 未披露；生命周期分层是产品功能，不能等同 GC 算法 [F2]。 |
| 12. 上层 | 多客户端共享文件访问 [F1]。 |
| 13. 覆盖写 | 文件接口支持相应文件更新；内部实现层未披露。 |
| 14. namespace | EFS 暴露文件/目录 namespace；其内部 metadata 数据库与实现未披露 [F1]。 |
| 15. 借鉴 | 把可验证 API 与未知内部实现分开；用故障域描述产品选项；先定义多客户端一致性需求。 |
| 16. 原始资料 | [F1] EFS 介绍；[F2] 文件系统类型。 |

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 先从文件语义和多客户端需求倒推底座，而不是假设使用某个其他产品的存储节点。
2. 将 region/AZ 级耐久承诺与内部 replica/EC 算法分别记录。
3. 对未公开机制保留“待证实”，为后续论文或官方演讲留出核验入口。

## 一手资料

- [F1] AWS，What is Amazon EFS?
- [F2] AWS，EFS Features / Regional and One Zone file systems。

[F1]: https://docs.aws.amazon.com/efs/latest/ug/whatisefs.html
[F2]: https://docs.aws.amazon.com/efs/latest/ug/features.html
