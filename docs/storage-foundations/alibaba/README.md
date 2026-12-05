# Alibaba：Pangu 2.0

适用范围：FAST'23 论文描述 Pangu 作为统一存储平台的性能演进，尤其 Pangu 2.0 的 FlatLogFile 与用户态存储设计 [A1]；NSDI'21 是独立的 RDMA 研究 [A2]。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | Alibaba Pangu；论文以 OSS、NAS、EBS 等为上层服务示例 [A1] §2–3。 |
| 2. 抽象 | Pangu 2.0 持久化层以 append-only FlatLogFile 统一接口，底层以 chunk 组织 [A1] §3.1。 |
| 3. 单元 | FlatLogFile、chunk、sector unit；论文给出可变长 chunk 例如 1 MB–2 GB，EBS 示例的 95% / 99% 分位为 64 MB / 286.4 MB，这些是论文时代的示例而非当前全局上限 [A1] §3.1.3。 |
| 4. 写语义 | FlatLogFile append-only；USSFS 暴露 chunk open、close、seal、format、read、append 等接口 [A1] §3.1.1、3.2.3。 |
| 5. Placement | masters 管 chunk 元数据；客户端获取位置后直接与 chunkserver 通信并协调复制/EC [A1] §2.1、3.1.2。精确 placement 算法未披露。 |
| 6. 位置元数据 | namespace service 管目录/名称，stream metadata 管 file→chunk 与 chunk 位置；分层、分片 [A1] §2.1、3.1.4。 |
| 7. Durability | 客户端协调复制及 EC；论文的 chasing 示例使用 MaxCopy=3、MinCopy=2，属于具体示例而不是所有配置的承诺 [A1] §3.1.2、3.2.2。 |
| 8. Consistency | 论文说明复制协议与 chasing；本次资料不足以将所有数据写路径标为 Raft/Paxos，也不能仅从 master 的存在推断其共识协议 [A1]。 |
| 9. LocalStore | USSOS 在用户态整合网络与存储，采用自包含 chunk 布局和 append-only USSFS [A1] §3.1.3、3.2；不能简单等同于“裸 SPDK 即全部引擎”。 |
| 10. Network | 论文明确使用 RDMA，提到 DPDK、SPDK 等用户态技术；具体协议及部署依版本/路径而异 [A1] §3.2.1；[A2]。 |
| 11. GC | 论文说明上层可用映射更新与 GC 压缩历史数据；不要假设每个服务采用相同 GC 算法 [A1] §3.1.1。 |
| 12. 上层 | 论文列举 OSS、NAS、EBS、PolarDB、MaxCompute 建在 Pangu 之上；不推断每个产品的全部内部路径完全相同 [A1] §1。 |
| 13. 覆盖写 | 由 FlatLogFile 上层构造 key-value-like 映射、记录新版本并处理旧数据 [A1] §3.1.1；论文未证明每个上层产品使用相同映射表。 |
| 14. namespace | namespace service 管目录树与文件名；stream metadata 管文件到 chunk [A1] §2.1。 |
| 15. 借鉴 | 从统一 append 核心设计适配层；明确客户端复制责任；把数据布局与 GC 一起设计。 |
| 16. 原始资料 | [A1] FAST'23 Pangu 演进论文；[A2] NSDI'21 云存储与 RDMA。 |

## 关键路径

上层将逻辑更新转成 FlatLogFile 追加及映射更新；客户端从 master 获取 chunk 信息并执行数据 I/O。论文的 USSOS 采用 run-to-completion 和用户态资源管理，USSFS 面向追加型 chunk 而非完整 POSIX 文件语义 [A1] §3.1–3.2。

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 先决定一个公共持久化接口的语义边界，再让对象、块、文件适配层决定是否维护版本映射。
2. 如果复制/EC 由 SDK 驱动，必须设计客户端失败、幂等、writer fencing 和一致性确认，不能只讨论正常写性能。
3. 把 chunk 格式、校验、回收与 crash recovery 作为同一组设计，评估自包含记录的恢复成本。

## 一手资料

- [A1] Li 等，*More Than Capacity: Performance-oriented Evolution of Pangu in Alibaba*，FAST 2023，§2–3；[论文 PDF](https://www.usenix.org/system/files/fast23-li-qiang_more.pdf)。
- [A2] *When Cloud Storage Meets RDMA*，NSDI 2021，阿里云 Pangu 相关研究。

[A1]: https://www.usenix.org/system/files/fast23-li-qiang_more.pdf
[A2]: https://www.usenix.org/system/files/nsdi21-gao.pdf
