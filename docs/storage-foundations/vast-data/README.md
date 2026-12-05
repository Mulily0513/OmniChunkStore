# VAST Data：DASE / Element Store / DataStore

适用范围：VAST 官方架构和产品说明 [V1]–[V4]。供应商能力说明可证明其公开描述的接口和设计目标；内部算法与故障协议只有在资料明确披露时才能作为结论。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | VAST Data，DASE（Disaggregated Shared Everything Architecture）及 DataStore [V1] [V2]。 |
| 2. 抽象 | Element Store；官方将 file、object 等称为 element，并提供多协议视图 [V2] [V3]。 |
| 3. 单元 | 厂商将 element 定义为逻辑数据单元；内部持久化 block/stripe 的常用大小和上限未在本次来源中披露。 |
| 4. 写语义 | 对外提供文件、对象及 NVMe/TCP 块接口；不同协议的覆盖、版本和内部布局不能直接视为相同 [V3] [V4]。 |
| 5. Placement | DASE 分离计算和共享持久状态，独立扩展计算与容量 [V1]；每 element 的放置算法未充分披露。 |
| 6. 位置元数据 | 系统 metadata 为共享状态 [V1]；未证实每数据单元的记录形式及具体 KV/数据库实现。 |
| 7. Durability | 官方介绍 EC 及相关数据保护设计 [V2]；具体版本可选的保护级别、更新确认与修复条件应以其文档为准。 |
| 8. Consistency | 官方用 ACID 描述 element 层 [V2]；不足以据此还原其 data path 的共识算法或所有跨协议并发行为。 |
| 9. LocalStore | 厂商说明共享闪存等分离式介质；具体 segment、索引及 crash recovery 的完整实现未公开 [V1] [V2]。 |
| 10. Network | 内部网络细节与配置需另查；公开 block 前端支持 NVMe/TCP [V4]，不能推出内部通道均为 RDMA。 |
| 11. GC | 具体 compaction、discard 和 snapshot 引用回收的实现/参数未在本次来源中披露。 |
| 12. 上层 | NFS/SMB 文件、S3 对象；还提供 NVMe/TCP 块接口及其他数据服务 [V3] [V4]。 |
| 13. 覆盖写 | 文件 / 块接口支持应用更新语义；映射到内部布局的具体算法未披露。 |
| 14. namespace | 官方说明同一数据可通过文件与对象协议访问，前提是对应的访问配置和协议规则 [V3]；不能据此推论 block 一定共享同一文件名空间。 |
| 15. 借鉴 | 将计算与状态分离作为可验证选项；为多协议同一数据定义语义；不要猜测未公开的写路径。 |
| 16. 原始资料 | [V1]–[V4] VAST 官方架构、协议和产品文档。 |

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 把无状态服务与有状态 placement / metadata / storage 拆开评估，尤其关注独立扩容后的网络和故障域成本。
2. 如果对象和文件共享数据，应定义授权、名字映射、原子性和缓存失效边界。
3. 商业资料只给结果时，用可验证的能力和限制填写对照表，不反推其内部细节。

## 一手资料

- [V1] VAST，DASE 架构概念。
- [V2] VAST，How VAST Data's Solutions Work，Element Store 和 EC 设计的厂商说明。
- [V3] VAST，多协议存储访问文档。
- [V4] VAST，DataStore 产品说明，包括 NVMe/TCP。

[V1]: https://www.vastdata.com/glossary/disaggregated-shared-everything-architecture-dase
[V2]: https://www.vastdata.com/platform/how-it-works
[V3]: https://kb.vastdata.com/documentation/docs/overview-of-multi-protocol-storage-access
[V4]: https://docs.vastdata.com/docs-5-5/docs/the-vast-datastore
