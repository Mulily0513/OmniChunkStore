# Apple：FoundationDB、Record Layer 与 CloudKit

适用范围：FoundationDB / Record Layer 是面向事务与结构化数据的底座；CloudKit 论文证明 Record Layer 的实际使用 [P1]。这与面向大数据块的通用 persistence substrate 属于不同问题。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | Apple FoundationDB（FDB）、FoundationDB Record Layer 与 CloudKit 的已公开关系 [P1] [P2]。 |
| 2. 抽象 | FDB 有序事务 KV；Record Layer 在其上提供 record-oriented 模型和索引；CloudKit 使用该层 [P1] [P2]。 |
| 3. 单元 | FDB 普通 KV 的单个 value 上限为 100 kB；更大的逻辑值需分段/其他设计 [P3]。它不是 CloudKit asset 的大小上限。 |
| 4. 写语义 | FDB 提供事务 KV 读写；Record Layer 提供记录更新。是否 append/seal bulk blob 在所核资料中未披露 [P1] [P2]。 |
| 5. Placement | FDB 有分布式数据与复制；CloudKit asset 具体 placement 和每 blob 位置记录未披露 [P2]。 |
| 6. 位置元数据 | FDB 是数据/元数据组织的事务 KV；未发现证据证明 CKAsset 字节位置就保存在某个公开的同一底层 blob store。 |
| 7. Durability | FDB 通过复制保护 KV [P2]；CloudKit asset 的副本/EC 方案未披露。 |
| 8. Consistency | FDB 提供 ACID transactions [P2]；不应把它扩大为 CloudKit 大文件字节路径一定经过相同事务协议。 |
| 9. LocalStore | FDB 支持不同存储引擎/部署配置；该资料不足以还原 CloudKit asset 的服务器本地布局。 |
| 10. Network | 应用通过 CloudKit API 与服务交互；服务内部 TCP / RDMA 与 bulk data 路径未在本次资料中披露。 |
| 11. GC | Record、索引和 asset 生命周期在应用/服务层关联；大文件存储的物理回收机制未披露。 |
| 12. 上层 | CloudKit 使用 Record Layer 承载大量独立数据库 [P1]；不能凭此证明 iCloud Drive / Photos 数据全部使用相同物理路径。 |
| 13. 覆盖写 | 事务性结构化更新由 FDB/Record Layer 处理；大 asset 更新的持久化实现未披露。 |
| 14. namespace | FDB KV 子空间及 Record Layer 的记录/索引表达，与 CloudKit 容器、record namespace 需区分 [P1] [P2]。 |
| 15. 借鉴 | 用强事务底座管理结构化元数据；大对象单独核实流转；明确 record 与外部数据的关联和一致性。 |
| 16. 原始资料 | [P1] Record Layer 论文；[P2] [P3] FDB 文档；[P4] CKAsset 文档。 |

## CloudKit BLOB / iCloud 文件的问题

[P4] 明确 CKAsset 文件数据与引用它的 record 分开存储，并维持关联。**它没有披露这些字节最终落在哪个产品、哪个持久化引擎，或 iCloud Drive / Photos 是否共用它。** FDB 提供大值分段示例 [P3]，也不能因此证明 CloudKit 的 CKAsset 使用该实现。

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 事务 metadata store 与大对象 data store 可以组合，但必须明确记录引用和字节可用性之间的提交顺序。
2. 对大对象设计分段、独立生命周期和 crash 清理，不能把单条 KV 的语义当作无限大小的 blob。
3. 多租户 record schema 和 namespace 与 bulk placement 是不同层的扩展问题。

## 一手资料

- [P1] Apple，*FoundationDB Record Layer: A Multi-Tenant Structured Datastore*，2019。
- [P2] FoundationDB 官方文档，事务 KV 与数据模型。
- [P3] FoundationDB，Managing Large Values and Blobs。
- [P4] Apple Developer，CKAsset；只说明 API 级的 record/asset 关系。

[P1]: https://machinelearning.apple.com/research/foundationdb-record-layer-a-multi-tenant-structured-datastore
[P2]: https://apple.github.io/foundationdb/
[P3]: https://apple.github.io/foundationdb/largeval.html
[P4]: https://developer.apple.com/documentation/cloudkit/ckasset
