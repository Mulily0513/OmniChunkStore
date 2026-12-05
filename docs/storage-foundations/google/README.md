# Google：Colossus

适用范围：Google Cloud 2021 架构说明 [G1] 与 2025 数据放置说明 [G2]。Google 并未在所核资料中公开一份覆盖所有实现细节的完整 Colossus 论文。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | Google Colossus，Google 内部与 Cloud 产品共用的分布式存储基础设施 [G1] [G2]。 |
| 2. 抽象 | 文件式、append-only 编程模型；数据服务由 D server 提供 [G2]。不要直接把应用对象等同于 D server 的内部单位。 |
| 3. 单元 | 具体 chunk/extent 大小、最大文件大小及所有内部编码粒度：本次核对资料未披露。 |
| 4. 写语义 | 文档称 Colossus 文件模型 append-only；对外块设备和数据库的 overwrite 语义在其他层实现，具体映射未披露 [G2]。 |
| 5. Placement | 客户端向 Curator 查询元数据，直接访问 D server；Custodian 负责耐久与空间均衡；2025 文章介绍按 workload 进行 SSD 缓存/放置的 L4 [G2]。无证据称其为 CRUSH。 |
| 6. 位置元数据 | Curator 管文件系统元数据；2021 文章明确使用 Bigtable 存文件元数据，并另在整体服务架构中提到 Spanner [G1]。不应把两种表述合成“所有 Colossus 元数据都在 Spanner”。 |
| 7. Durability | Google 的 BigQuery 存储介绍明确提到 Colossus 的 erasure encoding；2025 文档描述副本混合放置 [G2] [G3]。不同路径的 EC / 复制组合与确认条件未完整披露。 |
| 8. Consistency | 所核 Colossus 资料未完整说明文件数据的副本确认协议；Spanner 的共识设计不能直接视为 Colossus 每个数据写入的协议。 |
| 9. LocalStore | D server 管 HDD/SSD [G2]；具体本地文件系统、WAL 与引擎版本未披露。 |
| 10. Network | 元数据与数据分别访问，客户端直连 D server [G2]；传输协议和 RDMA 使用范围未披露。 |
| 11. GC | Custodian 负责 durability 与空间均衡 [G2]；具体删除、compaction、空间回收策略未完整披露。 |
| 12. 上层 | Cloud Storage、Firestore、Google 产品；2025 文章明确列举 Spanner、Hyperdisk ML 等场景 [G1] [G2]。不能据此断言每个产品的全部数据均使用同一路径。 |
| 13. 覆盖写 | 存储底座文件为 append-only；上层块设备等需要处理可变逻辑映射，具体实现未披露 [G2]。 |
| 14. namespace | Curator 提供文件创建、删除等元数据控制操作；更上层产品提供各自 namespace [G1] [G2]。 |
| 15. 借鉴 | 控制 / 数据分离；根据访问模式管理多介质位置；客户端缓存与服务器后台职责明确。 |
| 16. 原始资料 | [G1] 2021 Colossus 介绍；[G2] 2025 放置与 SSD 设计。 |

## 路径

客户端联系 Curator 获取元数据，然后直接与 D server 交互。Custodian 关注数据耐久、可用性及空间平衡；L4 是所述 SSD caching / placement 的调度系统 [G2]。2025 文章描述混合放置策略可把一个副本放在 SSD，不能据此推断所有 workload 的副本数或 EC 参数。

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 把协议语义、placement 策略和介质策略做成可独立演进的层。
2. 区分 metadata lookup、数据直连和后台修复的职责与负载。
3. 引入缓存或分层前，定义热点识别、失效、重建以及慢副本的退化路径。

## 一手资料

- [G1] Google Cloud，*Colossus under the hood*，2021；Curator / Bigtable / client 章节。
- [G2] Google Cloud，*How Colossus optimizes data placement for performance*，2025；Background 与 SSD placement 章节。
- [G3] Google Cloud，*BigQuery Admin reference guide: Storage internals*，2021；Colossus erasure encoding。

[G1]: https://cloud.google.com/blog/products/storage-data-transfer/a-peek-behind-colossus-googles-file-system
[G2]: https://cloud.google.com/blog/products/storage-data-transfer/how-colossus-optimizes-data-placement-for-performance
[G3]: https://cloud.google.com/blog/topics/developers-practitioners/bigquery-admin-reference-guide-storage
