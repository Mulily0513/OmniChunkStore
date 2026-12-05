# AWS：分别研究 S3、EBS、Aurora 和 EFS

AWS 的资料应按产品和层次拆开。下面是本次一手资料能建立的关系，不将未公开的共用实现填为事实。

| 产品 | 本次可直接证实 | 不能由此推出 |
|---|---|---|
| [S3 / ShardStore](s3-shardstore.md) | SOSP'21 描述 S3 的新 key-value storage node、节点本地 LSM + extent 布局 | ShardStore 是整个 S3 的唯一层，或其他 AWS 存储全部基于它 |
| [EBS / Physalia](ebs-physalia.md) | NSDI'20 说明 Physalia 作为 EBS 副本配置的 control-plane master，论文描述简化的 chain replication | Physalia 保存全部 EBS 用户数据，或所有数据写直接经过它 |
| [Aurora](aurora.md) | SIGMOD'17 描述数据库 redo log 驱动的分布式存储、10 GB 段与 6 副本示例 | Aurora 与 S3/EBS/EFS 共用同一个底层节点实现 |
| [EFS](efs.md) | 官方说明 NFS 文件服务、Regional / One Zone 的产品能力 | 其元数据引擎、chunk 布局或内部 substrate 与某一其他产品相同 |

**研究问题：四者是否共享一个 Tectonic 式持久化底座？** 本次检索的一手资料没有提供足够证据证明，也不能证明内部完全没有共享组件。应把结论标记为“未公开 / 未证实”，而不是回答肯定或否定。

AWS 对外也有明确的跨产品关系，例如 [EBS snapshot 可存放到 S3](https://docs.aws.amazon.com/ebs/latest/userguide/EBSFeatures.html)。这是备份数据路径，不等于在线 EBS volume 的 data plane 就是 S3 / ShardStore。

四篇子文件各自按 16 个共同字段记录，避免把服务级 API、存储节点实现、控制平面和数据库专用存储混成一张图。
