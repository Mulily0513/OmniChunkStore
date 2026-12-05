# DAOS：Object / KV / Array 数据模型

适用范围：DAOS 2.4 数据模型 [D1]、2.6 架构 [D2] 与公开实现文档 [D3]。DAOS 是开源项目，不是单一云厂商内部系统；底层介质和部署方式随版本发展。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | DAOS，面向分布式高性能工作负载的对象存储栈 [D1] [D2]。 |
| 2. 抽象 | pool → container → object；原生多层键使用 dkey/akey，value 可为 single value 或 array [D1]。 |
| 3. 单元 | dkey/akey 可变长；single value 和 fixed-size element array 语义不同，具体大小/上限按版本 API 核验 [D1]。 |
| 4. 写语义 | array 元素支持局部更新；single value 不能部分覆盖；container 以 epoch/MVCC 管理版本和快照 [D1]。 |
| 5. Placement | object class 规定复制/EC、striping；dkey 提供 locality，副本/分片仍可分布到多个 target [D1] [D3]。 |
| 6. 位置元数据 | pool map 和 object layout / class 驱动 target 选择；各版本对逐对象映射和重建细节需继续读源码 [D1] [D3]。 |
| 7. Durability | 不同 object class 选择复制或 EC 与布局参数 [D1]。 |
| 8. Consistency | container 是事务/版本管理单位，事务可组合多个对象更新；以 epoch 排序实现 MVCC。不要将此泛化成“所有数据写每次都经过 Raft” [D1]。 |
| 9. LocalStore | VOS 管本地版本化对象，使用 SCM/NVMe 的架构随版本/配置变化 [D2] [D3]；不得假定机器必须具有某一种已停产介质。 |
| 10. Network | DAOS 使用 OFI（libfabric）通信；实际 provider/网卡/协议与部署配置相关，不能将 OFI 等同必然是 RoCE [D2]。 |
| 11. GC | 旧 epoch / 覆盖版本可聚合，快照可保留指定 epoch [D1]。 |
| 12. 上层 | POSIX/DFS、HDF5、MPI-IO、Hadoop 等通过上层适配使用原生模型 [D2]。 |
| 13. 覆盖写 | array 的局部更新由原生对象模型和版本处理；single value 整值更新规则不同 [D1]。 |
| 14. namespace | container 提供私有对象空间；POSIX 目录命名语义由 DFS/POSIX 层提供 [D1] [D2]。 |
| 15. 借鉴 | 用 object class 表达布局策略；按对象类型定义更新语义；快照与版本回收统一设计。 |
| 16. 原始资料 | [D1]–[D3] 官方文档和源码。 |

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 不必强迫所有工作负载共享同一 overwrite 语义；区分 single-value、array 和 immutable payload。
2. 把容错与 striping 作为可配置 class/policy，并明确其是否可变更、怎样迁移。
3. 做快照前明确版本的可见性、retention 以及后台聚合何时可清理。

## 一手资料

- [D1] DAOS v2.4 Storage Model：pool/container/object、dkey/akey、object class、epoch。
- [D2] DAOS v2.6 Architecture：OFI、VOS、上层适配与介质。
- [D3] DAOS 开源 Object 目录设计说明。

[D1]: https://docs.daos.io/v2.4/overview/storage/
[D2]: https://docs.daos.io/v2.6/overview/architecture/
[D3]: https://github.com/daos-stack/daos/blob/master/src/object/README.md
