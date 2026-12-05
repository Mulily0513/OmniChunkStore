# OmniChunkStore：由上层语义到六层设计

这份文件是基于各系统公开设计提出的**待讨论问题**，不是已经批准的架构方案。先确定 workload 和语义，再选 placement、共识和 SPDK/RDMA。

## 当前仓库可验证的起点

- Pool 的协议枚举区分 mutable 与 immutable：[monitor.proto](../../api/proto/monitor/monitor.proto)。
- 数据面协议同时定义 create-only 的 put，以及带 offset 的 write/read：[chunkserver.proto](../../api/proto/chunkserver/chunkserver.proto)。接口声明不等于所有路径都具备完全相同的一致性保证。
- PG 管理代码分别管理 mutable 与 immutable 路径：[pg/manager.cc](../../src/chunkserver/pg/manager.cc)。
- OSD 具有 transport 与 bdev 选择；需针对具体模式、SDK、测试和部署版本验证：[osd.cc](../../src/chunkserver/osd/osd.cc)。

以上只是本次读取到的代码入口，不是对当前所有实现能力、可靠性或生产成熟度的全面审计。

## 1. 对外抽象

先分别为对象、文件、块和数据库调用方写出：地址空间、创建、更新、删除、排序、原子性和快照需求。至少比较：

| 候选 | 核心问题 | 参考 |
|---|---|---|
| 可变 object 接口 | offset 覆盖的原子性、单对象与跨对象事务如何定义？ | [Ceph](ceph/README.md)、[DAOS](daos/README.md) |
| append / seal 底座 + 上层映射 | 谁分配 offset、切换版本、回收旧数据？超时重试如何幂等？ | [Pangu](alibaba/README.md)、[ByteStore](bytedance/README.md)、[Azure](microsoft/README.md) |
| 按 workload 暴露多个模式 | 客户端如何发现能力？转换和共享数据时是否需要额外协议？ | [Meta](meta/README.md)、[Baidu](baidu/README.md) |

## 2. Pool / durability

明确策略作用于 pool、object、block 还是 chunk；为 replica、EC、故障域、最小确认数和可用性约束分别定义配置及生效点。若支持 replica→EC：要明确数据是否已经对外可读、旧副本何时能删、转换中断如何重试。

## 3. Placement

比较三类方案的代价：PG 聚合后计算节点；逐 chunk 记录位置；计算初始位置并允许异常映射。记录扩缩容搬迁量、metadata 访问量、热点倾斜、故障修复并发和客户端缓存版本。PG、BRG 与 protection group 各自有不同职责，不能只看名称。

## 4. Consistency

分别画四条流程：namespace 更新、placement 更新、mutable payload 写、immutable payload 发布。对每条流程标出谁发起、确认条件、失败重试、fencing 和可见性线性化点。不能只写“使用 Raft”；应明确 Raft 管理什么状态，以及 payload 是否进入日志。

## 5. LocalStore

对固定测试数据验证 append-only、extent 与可变对象布局：空间放大、覆盖写放大、checksum、索引恢复和 GC 阻塞。定义在 crash 时“数据已写入、索引未提交”“索引已提交、旧空间尚未回收”等中间状态。

## 6. Network / data plane

分别标出 client→metadata、client→storage 和 storage→storage；为每条路径确定代理/直连、分片、重试、backpressure 和 CPU 模型。TCP 与 RDMA 可以作为同一个语义接口的不同实现，性能测试要注明 RNIC 与 Soft-RoCE、单机/跨节点和落盘介质。

## 建议的验证顺序

1. 用 1 个最小场景先写完整语义契约：写入、重复请求、读取、删除、故障后结果。
2. 在多副本与 EC 切换、leader 切换、客户端超时、节点/磁盘断电处注入故障，检查不变量。
3. 固定硬件、数据集、缓存、并发、故障域和耐久级别，再比较吞吐、延迟分布、CPU、空间/写放大与恢复时间。
4. 对文献中的 2 GiB、512 KB 或 4/6 等数字仅作为实验起点；不在没有工作负载数据时直接硬编码为项目默认值。
