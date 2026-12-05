# ByteDance：ByteStore、ByteDrive 与 DisCoGC

适用范围：FAST'26 的论文主题是 ByteDrive / ByteStore 的垃圾回收 DisCoGC；其 §2 同时披露二者的架构、数据布局和读写映射 [B1]。论文是某个实际系统与 workload 的设计，不等价于所有字节产品的全部实现。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | ByteDance ByteStore 持久化层，ByteDrive 是其上的虚拟块设备服务 [B1] §2。 |
| 2. 抽象 | ByteDrive volume → segment；ByteStore LogFile → chunk → chunk replica [B1] 图 3。 |
| 3. 单元 | 论文设计 LogFile 最大 2 GiB；chunk 大小可配，通常数十到数百 MiB。ByteDrive I/O 以 4 KiB block 为粒度、volume 以 128 KiB stripe 在 segment 间轮转 [B1] §2.1–2.2；这些是各层不同单位。 |
| 4. 写语义 | ByteStore 提供 append、offset read、seal；sealed LogFile 不再修改。ByteDrive 对用户提供随机读写和 trim [B1] §2。 |
| 5. Placement | BlockMasters 记录 segment→BlockServer，客户端缓存；MetaServer 保存 chunk 位置；chunk replica 放在不同 ChunkServer [B1] §2。具体选点算法未披露。 |
| 6. 位置元数据 | MetaServer 保存 LogFile 属性、chunk 长度与副本位置；Segment 层的 LSM-tree 维护 LBA→最新 ByteStore 物理地址 [B1] §2。 |
| 7. Durability | chunk 可采用复制或 EC；论文图 5 例子采用三副本，不能把示例推广成所有配置 [B1] §2.2。 |
| 8. Consistency | 重客户端 SDK 负责复制/EC 协议、重试及 backup read；论文未完整披露所有写确认和共识协议 [B1] §2.2。 |
| 9. LocalStore | ChunkServer 自研用户态文件系统 UFS；chunk replica 以文件组织，论文的 4 KiB sector 包含校验头和数据 [B1] §2.2.2。 |
| 10. Network | SDK、BlockServer 与 ChunkServer 分层；该论文未提供可推广到全部路径的 TCP/RDMA 结论 [B1]。 |
| 11. GC | DisCoGC 组合 discard 和 compaction，处理多层地址对齐及批量元数据更新 [B1] §4。 |
| 12. 上层 | 论文列举 ByteDrive、TOS、NAS、ByteGraph、ByteNDB 建在 ByteStore 上；论文重点分析 ByteDrive，其他上层的具体数据路径不应由此臆测 [B1] §1–2。 |
| 13. 覆盖写 | ByteDrive Segment 层压缩后追加，LSM-tree 将 segment LBA 指向最新位置；旧数据进入回收路径 [B1] §2.1。 |
| 14. namespace | ByteDrive volume/segment 与 ByteStore LogFile 元数据分离；论文不提供一个覆盖所有文件/对象产品的统一 namespace 方案 [B1]。 |
| 15. 借鉴 | 建立覆盖写映射层；给 seal / GC 定义回收单位；关注上下层分配单位与 discard 对齐。 |
| 16. 原始资料 | [B1] FAST'26 DisCoGC 论文与会议页。 |

## 随机写如何落到 append-only 底座

1. 用户对 volume 的逻辑区间写入；Volume 层确定相关 segment。
2. Segment 层把数据处理为可追加记录，写入 ByteStore 活跃 LogFile。
3. 记录成功后维护 LBA→最新位置映射；旧位置形成待回收垃圾。
4. DisCoGC 根据数据有效性决定 discard 或 compaction；UFS 的 allocation unit 和校验头会影响边界对齐 [B1] §2.1–2.2、§4。

这里是跨层协议，不能只实现一个“append”，就认为 overwrite、映射持久化和崩溃恢复已经解决。

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 对 mutable 语义明确逻辑地址映射、持久化顺序、断电恢复和旧版本可回收条件。
2. 为不可变段设置可配置的最大大小，并衡量 metadata 开销与迁移、修复、GC 粒度。
3. 在接口里表达失效范围时，同时验证各层对齐、checksum 和部分写对空间回收的影响。

## 一手资料

- [B1] Bian 等，*Discard-Based Garbage Collection for Distributed Log-Structured Storage Systems in ByteDance*，FAST 2026，§2、图 3–5、§4；[论文 PDF](https://www.usenix.org/system/files/fast26-bian.pdf)。

[B1]: https://www.usenix.org/system/files/fast26-bian.pdf
