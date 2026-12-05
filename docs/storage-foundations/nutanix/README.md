# Nutanix：AOS Distributed Storage Fabric

适用范围：Nutanix 2021 工程文章 [U1] 与 AOS 管理资料 [U2]。AOS 持续演进；Cassandra、RocksDB、OpLog 和 Autonomous Extent Store 的职责随具体版本及工作负载变化。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | Nutanix AOS Distributed Storage Fabric，关联 vDisk、extent store 和 metadata store [U1] [U2]。 |
| 2. 抽象 | 面向 VM 的 vDisk；extent store 以 extent 管理用户数据 [U1]。 |
| 3. 单元 | extent、extent group、OpLog 等粒度随版本/配置变化；不将某个非官方常用值写成系统统一上限。 |
| 4. 写语义 | vDisk 对用户提供随机读写；AOS 指南说明随机 I/O 可进入 OpLog 并流向 extent store [U2]。 |
| 5. Placement | extent store 管理数据与迁移，后台系统负责层次与数据移动 [U1]；具体 hash、每 extent 放置算法未在本文资料中披露。 |
| 6. 位置元数据 | 2021 工程文章描述全局元数据和按本机磁盘保存的本地布局元数据；把物理布局 metadata 下沉并引入 RocksDB [U1]。 |
| 7. Durability | AOS 部署可配置复制/容错策略；不同版本和产品选项需按具体配置核验 [U2]。 |
| 8. Consistency | 2021 描述经过修改的 Cassandra metadata store 使用变体 Paxos；旧数据路径曾受 metadata Paxos 影响，后续下沉本地布局。不能断言当前每笔用户写都经过同一全局 Paxos [U1]。 |
| 9. LocalStore | 文章描述本地 RocksDB 保存靠近 extent 的物理布局 metadata；AOS 指南描述 OpLog 与 extent store [U1] [U2]。 |
| 10. Network | 多节点存储通信使用的具体传输与硬件组合未在本次核对材料中充分披露。 |
| 11. GC | background data management 负责 GC、tiering、迁移和去重等任务 [U1]。 |
| 12. 上层 | VM block 是所核 AOS 架构的明确场景；Nutanix 也提供 Files、Objects 等产品 [U2] [U3]，具体版本的内部共享边界需单独核验。 |
| 13. 覆盖写 | 对外块随机写由 OpLog / extent store 等组合处理；不可据此断言任何写入都走完全相同路径 [U2]。 |
| 14. namespace | vDisk、文件、对象各自提供不同上层语义；统一元数据的具体跨产品 namespace 实现未完整披露。 |
| 15. 借鉴 | 全局/本地 metadata 分层；针对随机写的单独路径；监测 metadata 共识造成的额外网络跳数。 |
| 16. 原始资料 | [U1] Nutanix 工程文章；[U2] 管理指南；[U3] 官方产品说明。 |

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 决定哪些 layout 元数据可放在 OSD 本地、哪些全局状态必须一致复制；不要把两者混成同一张表。
2. 观察 metadata 共识是否位于每次写入的关键路径，以及缓存失效和故障重试成本。
3. 对覆盖写、顺序写、垃圾回收和数据分层分别采样，避免用单一吞吐数字评价整个引擎。

## 一手资料

- [U1] Nutanix Engineering，*RocksDB at Nutanix*，2021：metadata 分层与 extent store 演进。
- [U2] Nutanix，Acropolis Advanced Administration Guide，Distributed Storage Fabric I/O Path。
- [U3] Nutanix，Distributed Storage 产品说明。

[U1]: https://www.nutanix.dev/2021/03/10/rocksdb-at-nutanix/
[U2]: https://www.nutanix.com/content/dam/nutanix/documents/certifications/advanced-admin-aos.pdf
[U3]: https://www.nutanix.com/info/distributed-storage
