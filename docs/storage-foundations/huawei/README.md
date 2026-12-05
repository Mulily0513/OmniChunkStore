# Huawei：OceanStor Pacific / DROS / Plog

适用范围：OceanStor Pacific 8.2.1 文件服务配置指南 [H1]，以及 V800R001C20 版本的 2026 年官方技术白皮书 [H2]。二者所描述的产品版本不同，具体参数与语义以相应版本文档为准。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | Huawei OceanStor Pacific；[H1] 是 8.2.1 文件服务的逻辑架构，并非整个产品所有版本的实现说明。 |
| 2. 抽象 | DROS（Distributed Relational Object Service）承载文件/对象/HDFS 等非结构化语义；独立 block 模块处理结构化服务。两者经 index 映射到 persistence layer 的 Plog [H2] §3.1.1。 |
| 3. 单元 | Plog 是持久化层以固定大小管理的一组物理地址，按 Plog ID + offset 访问；具体固定大小与最大值在所核章节未给出 [H2] §3.1.1.3。 |
| 4. 写语义 | 白皮书明确 Plog 支持追加、不支持覆盖；文件与块等上层仍可提供对应的更新语义 [H2] §3.1.1.3。seal 操作未在所核章节确认。 |
| 5. Placement | persistence 路由使用 STORE DHT；选择 Plog 考虑节点/磁盘容量均衡，使用动态分区和磁盘选择 [H2] §3.2。 |
| 6. 位置元数据 | index 将 DROS 或 block 模块对象映射到 Plog；写入分配空间时建立 Plog ID + offset 到物理 LBA 的映射 [H2] §3.1.1.3、§6。具体元数据数据库未披露。 |
| 7. Durability | Plog 提供 EC 或多副本保护；persistence layer 负责跨节点数据冗余 [H2] §3.1.1.3–3.1.1.4。 |
| 8. Consistency | 上层语义和底层 Plog 有不同职责；本次未核实每条数据或元数据写路径分别采用何种共识与确认协议 [H2]。 |
| 9. LocalStore | persistence 分配 HDD/SSD 空间并通过 Plog 管理物理地址 [H2] §3.1.1.4；具体记录格式、WAL 与文件系统实现未完整披露。 |
| 10. Network | 白皮书明确若干 DPC / persistence 路径支持 RDMA，是否启用取决于服务路径和部署配置；不能推广为所有 I/O 都是 RDMA [H2] §6。 |
| 11. GC | 白皮书说明随机小 I/O 在 L1 cache 聚合、写成 full-stripe Plog [H2] §6；旧位置何时回收及具体 GC 协议在所核章节未完整披露。 |
| 12. 上层 | DROS 处理 file/object/HDFS；block 是独立服务模块，二者都通过 index 使用 Plog [H2] §3.1.1。 |
| 13. 覆盖写 | Plog 仅追加；文件等上层更新需要通过 index / 逻辑映射表达，所核章节未完整披露全部崩溃一致性步骤 [H2] §3.1.1.3、§6。 |
| 14. namespace | DROS 对非结构化服务共享 metadata；白皮书描述文件目录与对象 bucket 的多协议映射及语义差异 [H2] §3.5。 |
| 15. 借鉴 | 区分 DROS 和 block 语义、index 映射、Plog 持久化；把随机写聚合与 EC 全条带边界一起设计。 |
| 16. 原始资料 | [H1] 8.2.1 文件指南；[H2] 华为 Pacific 2026 技术白皮书；[H3] 相关专利背景。 |

## Plog 与上层映射

2026 白皮书将服务层分为非结构化的 DROS 与独立的 block 模块；index 层把二者的数据对象映射到 Plog，Plog 在持久化层提供追加型空间及 EC/多副本保护 [H2] §3.1.1。

文件服务的小随机写可先聚合，再以较大的 full-stripe I/O 写入 Plog [H2] §6。白皮书说明了模型和路径，但不等于已披露所有覆盖写的故障恢复顺序、seal 接口或精确 Plog 大小。不同版本不能无条件套用。

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 在共享 persistence 层之前，分别定义文件/对象与块服务的语义，再通过 index 显式映射到底层追加空间。
2. 单列 index 与 persistence 的提交顺序、版本、恢复和故障边界，不能只凭“append-only”判断正确性。
3. 比较小写聚合和 EC 全条带带来的写放大、延迟与缓存故障风险。

## 一手资料

- [H1] Huawei OceanStor Pacific 8.2.1，*Basic Service Configuration Guide for File*，PDF 第 22 页，表 2-1。
- [H2] Huawei OceanStor Pacific V800R001C20，2026-03-22 技术白皮书；PDF 第 26–28、31–34、136、140 页。
- [H3] Huawei 专利，Persistence logging over NVM Express；仅作为术语与潜在设计背景，不当作产品实现证明。

[H1]: https://e.huawei.com/marketingcloud/pep/asset/20000001/Material/8531ee67a3ff46bb8357ab1dbe831faa/M3T1A669N1135398169192399108/OceanStor%20Pacific%20Series%208_2_1%20Basic%20Service%20Configuration%20Guide%20for%20File%2003.pdf
[H2]: https://e-file.huawei.com/marketingcloud/pep/asset/20000001/Material/ff8ec196bb904501adc9883fb1fabb05/M3T1A590N1246192474976829508/Huawei%20OceanStor%20Pacific%20Series%20V800R001C20%20Technical%20White%20Paper_H1%202026_.pdf
[H3]: https://patents.google.com/patent/US12277315B2/en
