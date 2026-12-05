# 存储底座对照矩阵

调研截至 2026-11-09。表格是导航：每一格都受行中写明的**层次、时间和版本**约束，依据和原始链接见对应系统笔记。

**记号：**“是”表示该层有直接证据；“条件”表示仅在指定模式、产品或配置下成立；“未证实”表示本次资料不足，不能当作“不支持”。“覆盖写”是所标接口的语义，不自动代表底层原地覆盖；“PG”专指公开资料中明确出现的相关分组，不能把所有副本组强行叫 PG。

| 系统 / 分析层次 | 随机覆盖写 | append | seal / 版本封口 | 副本 / EC | PG 或类似分组 | 放置与位置元数据 | 依据 |
|---|---|---|---|---|---|---|---|
| Meta Tectonic，2021 文件接口 / block | 上层可构造其他语义；文件接口以追加为主 | 是 | 文件/块可 seal | 副本或 RS，按 block 配置 | 未证实 Ceph 式 PG | block→chunk 位置；客户端协调 | [Meta](meta/README.md) |
| Google Colossus，2025 文件模型 | 上层块/数据库语义另实现，具体映射未公开 | 是 | 未证实 | 副本和 erasure encoding；组合依路径 | 未证实 | Curator 元数据，D server 数据；L4 介质放置 | [Google](google/README.md) |
| Alibaba Pangu 2.0，FlatLogFile | FlatLogFile 上层映射实现更新 | 是 | USSFS chunk 支持 seal | 副本或 EC，客户端参与协议 | 未证实 Ceph 式 PG | master 管 file→chunk 与位置 | [Alibaba](alibaba/README.md) |
| ByteDance ByteStore，2026 LogFile | ByteDrive Segment 层映射覆盖 | 是 | LogFile seal | 副本或 EC | 论文描述 segment，未证实 Ceph 式 PG | MetaServer 记录 chunk 副本位置；LSM 映射 LBA | [ByteDance](bytedance/README.md) |
| Baidu Aries / PFS L3，2026 | BlockServer 适配层 | Aries EC 路径为追加型 | 未证实 | PFS 三副本与 Aries 在线 EC 分流 | PFS 有 BRG；与 Ceph PG 不同 | 文件 offset→BRG；上层映射新位置 | [Baidu](baidu/README.md) |
| Microsoft Azure Stream Layer，2011 | Partition Layer 表达上层更新 | 是 | extent seal | 复制；冷 sealed extent 可 EC | 未证实 Ceph 式 PG | Stream Manager 管 extent 副本，不逐次记录 append block | [Microsoft](microsoft/README.md) |
| Ceph RADOS，Reef | replicated 是；EC 覆盖需配置及支持 | 是 | 通用 seal 未证实 | pool 选择复制或 EC | PG 是核心管理粒度 | object→PG→CRUSH→OSD；OSD 本地仍有对象元数据 | [Ceph](ceph/README.md) |
| Huawei Pacific V800R001C20，2026 | 上层 index 将文件/块对象映射到追加空间 | Plog 是 | 未证实 | Plog 副本或 EC | 未证实 Ceph 式 PG | index：对象→Plog；Plog ID + offset→LBA；STORE DHT | [Huawei](huawei/README.md) |
| DAOS 2.4/2.6 object | array 可部分更新；single value 规则不同 | 未证实为统一接口 | epoch/MVCC 快照；并非等同 seal | object class 选副本或 EC | 未证实 Ceph 式 PG | object class、pool map、dkey locality | [DAOS](daos/README.md) |
| NetApp ONTAP / WAFL | 文件与块接口可更新 | 未证实为统一底座接口 | snapshot / 版本布局 | RAID/HA 等依配置 | 未证实 Ceph 式 PG | WAFL 文件元数据指向数据块 | [NetApp](netapp/README.md) |
| VAST DataStore / Element Store | 文件/块对外可更新；底层映射未披露 | 未披露 | 具体底层机制未披露 | 官方描述 EC；完整配置与确认协议待核验 | 未证实 | 共享 metadata；元素到物理位置算法未披露 | [VAST](vast-data/README.md) |
| Nutanix AOS，2021 元数据设计 | vDisk 可更新；有 OpLog / extent store 路径 | 未证实为统一底座接口 | 未证实 | 复制依配置；EC 细节待核验 | 未证实 Ceph 式 PG | Cassandra 类全局元数据 + 本地 RocksDB layout | [Nutanix](nutanix/README.md) |
| AWS S3 ShardStore，2021 节点内部 | S3 上层可更新；节点 extent 内不原地覆盖 | extent 顺序写 | extent reset；不可类比服务级 seal | 节点 shard 跨节点复制；全 S3 EC 未由此证明 | 未证实 Ceph 式 PG | 本地 LSM：shard→chunk；全局未披露 | [S3](aws/s3-shardstore.md) |
| AWS EBS / Physalia，2020 模型 | volume 可更新；内部映射未披露 | 未披露 | 未披露 | 同 AZ 复制；论文简化模型是链式复制 | 未证实 Ceph 式 PG | Physalia 管副本链配置，不保存全部用户数据 | [EBS](aws/ebs-physalia.md) |
| AWS Aurora，2017 数据库路径 | 页面逻辑更新由 redo 表达 | redo log 发送与处理 | 页面版本；不等同通用 seal | 六副本，4/6 写 quorum 为 2017 模型 | 论文有 protection group，不等同 Ceph PG | 10 GB segment→protection group，2017 模型 | [Aurora](aws/aurora.md) |
| AWS EFS，服务接口 | 文件可更新；内部映射未披露 | 未披露 | 未披露 | Regional / One Zone 冗余；内部算法未披露 | 未证实 | 文件 namespace 有公开接口，内部放置未披露 | [EFS](aws/efs.md) |
| Apple FoundationDB / Record Layer | 事务 KV / record 可更新 | 未证实为统一底层接口 | 事务版本；不等同 seal | FDB 复制；CloudKit asset 保护未披露 | 未证实 Ceph 式 PG | 有序 KV 分区；CKAsset 字节位置未披露 | [Apple](apple/README.md) |

## 不能从表中推导的结论

- “上层有块接口”不意味着底层具有原地覆盖接口；ByteDrive 是明确反例。
- “实现 EC”不意味着支持任意长度、任意偏移、所有模式下的原子覆盖写。Ceph Reef EC pool 需要单独配置和支持的后端。
- “元数据使用 Paxos/Raft”不意味着每个 payload 写都运行该共识；Tectonic、Azure、Physalia 分别有不同边界。
- S3 的节点内 extent、Azure 的 extent、DAOS 的 object class、Aurora 的 protection group，单位与职责不同，不能仅按名称比较。
- AWS 的 snapshot 写入 S3 是明确的跨产品数据路径；这不能证明 AWS 的在线块、文件、对象和数据库服务共享同一底座。
