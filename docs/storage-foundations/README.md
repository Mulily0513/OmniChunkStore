# 大厂存储底座公开资料：索引与横向对照

调研日期：2026-11-09。范围包括用户指定的 12 组对照对象，以及单独研究的 AWS、Apple。先看各公司 README 中的证据和版本，再看下表。本文是架构研究笔记，未宣称这些系统的公开设计与其当前全部生产部署完全相同。

[查看按接口、覆盖写、EC 与放置粒度展开的对照矩阵](comparison-matrix.md)。

[查看结合 OmniChunkStore 的六层设计问题与验证顺序](omnichunkstore-decision-guide.md)。

## 阅读顺序

- **核心必看**：[Meta](meta/README.md)、[Google](google/README.md)、[Alibaba](alibaba/README.md)、[ByteDance](bytedance/README.md)、[Baidu](baidu/README.md)、[Microsoft](microsoft/README.md)、[Ceph](ceph/README.md)、[Huawei](huawei/README.md)。
- **扩展对照**：[DAOS](daos/README.md)、[NetApp](netapp/README.md)、[VAST Data](vast-data/README.md)、[Nutanix](nutanix/README.md)。
- **单独处理**：[AWS](aws/README.md) 的 [S3](aws/s3-shardstore.md)、[EBS](aws/ebs-physalia.md)、[Aurora](aws/aurora.md)、[EFS](aws/efs.md)；[Apple](apple/README.md) 的 FoundationDB、Record Layer 与 CloudKit。

## 如何读表

各系统笔记均按同样的 16 项记录：系统、抽象、数据单元、写语义、placement、placement metadata、durability、consistency、LocalStore、network、GC、上层、随机覆盖写、namespace、三个借鉴点、原始资料。

- **已公开**：来源直接描述，带来源编号和章节或页面；产品文档的能力说明不自动等价于底层实现细节。
- **未披露**：本次检查的一手资料没有足够证据；不等于系统不具备该能力。
- **推断 / 借鉴**：从公开设计出发提出的设计思路，不是对产品当前实现的事实陈述。
- 同名词不一定同一层：例如 Tectonic 的 block、Ceph 的 PG、Azure 的 extent 与 ByteDrive 的 segment 粒度不同。
- 每篇论文只代表对应时间和路径。EC pool 与 replicated pool、用户 API 与底层接口、数据副本协议与元数据共识应分别判断。
- 表中“是”表示引用资料在限定层次和版本内提供证据；“未证实”不表示“不支持”。论文首页封面导致的页码差异以 PDF 页码为准。

## 横向对照

| 系统与证据范围 | 底层抽象 | 覆盖写的位置 | append / seal | 冗余与放置 | 关键证据 |
|---|---|---|---|---|---|
| Meta Tectonic，2021 文件系统与 2026 BLOB | file → block → chunk | 2021 文件接口以 append 和单写者为主；上层其他语义单独考察 | 文件追加；文件/块可 seal | 每 block 可选复制或 RS；记录 block→chunk 位置 | [Meta](meta/README.md) |
| Google Colossus，2021/2025 | 文件与底层数据片段 | 文件底座公开为 append-only；云产品的块覆盖语义在上层实现细节未披露 | append；seal 细节未证实 | 策略驱动副本和位置；元数据由 Curator 管理 | [Google](google/README.md) |
| Alibaba Pangu 2.0，FAST'23 | FlatLogFile → chunk | 上层维护映射与 GC | append；chunk 有 seal | 客户端执行复制或 EC，master 管理元数据 | [Alibaba](alibaba/README.md) |
| ByteDance ByteDrive/ByteStore，FAST'26 | volume → segment → LogFile → chunk | ByteDrive Segment 层的 LBA→最新位置映射 | append + seal；LogFile 最大 2 GiB 为论文设计 | 复制或 EC；每 chunk 有位置元数据 | [ByteDance](bytedance/README.md) |
| Baidu PFS L3 / Aries / MetaDB，2026 | BlockServer + Aries Blob/Stream | PFS 的 BlockServer 及适配层 | Aries 文档描述 append-only EC 路径；并非所有上层接口的语义 | 三副本和在线 EC 按 I/O 路径组合 | [Baidu](baidu/README.md) |
| Microsoft Azure Storage，2011 | stream → extent → append block | Partition Layer 表达 Blob/Table/Queue | stream append，extent seal | 复制；冷 sealed extent EC；Stream Manager 管位置 | [Microsoft](microsoft/README.md) |
| Ceph RADOS，Reef 文档 | pool → object → PG → OSD | RADOS 对象支持部分写；EC 覆盖有配置及版本条件 | append 支持；通用 seal 不在所核资料中 | pool 选复制或 EC；对象经 PG，CRUSH 算 OSD 集合 | [Ceph](ceph/README.md) |
| Huawei OceanStor Pacific，2026 白皮书 | DROS / block → index → Plog | 上层逻辑映射到底层追加空间 | Plog append；seal 未证实 | Plog 复制 / EC，持久化层使用 STORE DHT | [Huawei](huawei/README.md) |
| DAOS 2.4/2.6 | pool → container → object → dkey/akey → value/array | array 支持局部更新；single value 有不同规则 | 版本由 epoch/MVCC 管理；不是以 seal 为主要接口 | object class 选复制 / EC 和分布 | [DAOS](daos/README.md) |
| NetApp ONTAP / WAFL | WAFL 文件 / 数据块和元数据 | WAFL 与协议层组合，快照使用版本化布局 | 典型文件/块服务可更新；统一 append/seal 语义不适用 | RAID/HA 依型号配置；不应类比 CRUSH | [NetApp](netapp/README.md) |
| VAST Data DASE | Element Store，文件 / 对象等 element | 对外有文件、对象和块接口；底层更新单元未公开 | 未披露 | DASE 分离计算与共享存储；EC 机制见厂商文档，内部映射未披露 | [VAST](vast-data/README.md) |
| Nutanix AOS，2021 历史架构 | vDisk / extent store + OpLog | OpLog 与 extent store 结合，依据版本与负载 | 底座统一 append/seal 未披露 | 副本与本地性策略；全局和本地元数据分层 | [Nutanix](nutanix/README.md) |
| AWS S3 / EBS / Aurora / EFS | 四个独立公开路径 | 各自语义不同 | ShardStore 节点内 extent append；其余各看独立文件 | 未找到全产品共用单一底座的证明 | [AWS](aws/README.md) |
| Apple CloudKit / FDB | Record Layer → 事务有序 KV | FDB 事务与 Record Layer 更新；CKAsset 大文件路径未披露 | 不以通用 append/seal 表达 | FDB 分片与复制；不能等同 bulk-data 共享底座 | [Apple](apple/README.md) |

## 回到 OmniChunkStore：先问哪六个问题

1. **对外抽象**：统一底座是否提供可变对象、追加日志、不可变 chunk，还是若干相互独立的接口？哪些语义放在适配层？
2. **Pool / durability**：复制和 EC 的策略粒度是什么？数据确认、repair 与版本转换的安全边界是什么？
3. **Placement**：选择 object / chunk / PG 作为管理单位；位置是计算、记录，还是混合？扩容如何减少搬迁与元数据开销？
4. **Consistency**：分别画出 namespace、placement、mutable data 和 immutable data 的一致性；Raft 放在各自哪条确认链路上？
5. **LocalStore**：比较 append-only、extent、对象布局和文件后端；包括覆盖写放大、校验、空间回收及崩溃恢复。
6. **Network / data plane**：先确定元数据和数据流向，再决定 client SDK、代理、TCP/RDMA 与硬件 offload；单机 Soft-RoCE 的实验结果不能代替真实硬件性能。

仓库当前可作为讨论起点的代码：Pool 定义区分 [mutable / immutable](../../api/proto/monitor/monitor.proto)；PG 管理器中有 [mutable 与 immutable 路径](../../src/chunkserver/pg/manager.cc)；OSD 支持选择不同 [本地 bdev 与传输配置](../../src/chunkserver/osd/osd.cc)。这些只说明仓库当前可见设计，不证明已具备上表所有系统的能力。建议逐项核对代码和测试，而不是直接采用某个大厂标签。
