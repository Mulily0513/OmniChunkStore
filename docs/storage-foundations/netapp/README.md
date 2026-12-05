# NetApp：ONTAP / WAFL

适用范围：1994 年 WAFL 设计论文 [N1] 和 ONTAP 当前官方能力说明 [N2] [N3]。历史文件系统设计与现代 ONTAP 的全部集群实现不能直接画等号。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | NetApp ONTAP 与其 WAFL（Write Anywhere File Layout）存储虚拟化/布局层 [N1] [N2]。 |
| 2. 抽象 | 历史 WAFL 是文件系统设计；现代 ONTAP 对外支持 NAS、SAN 与 S3 等协议 [N1] [N3]。不能仅凭多协议断言所有接口内部是同一种固定大小 object。 |
| 3. 单元 | 1994/1995 WAFL 论文描述 4 KB 数据块 [N1] §3.1；不能据此断言现代 ONTAP 所有路径都使用同一分配或传输单位。 |
| 4. 写语义 | 文件 / 块提供可更新接口；WAFL 的 snapshot 利用元数据保留历史布局，涉及写入新位置的版本语义 [N1] [N2]。 |
| 5. Placement | WAFL 在卷与底层存储之上管理数据布局；集群级 placement 细节和型号差异未在这些资料中统一披露。 |
| 6. 位置元数据 | 文件系统元数据指向数据块；快照引用元数据而非复制全部数据 [N2]。 |
| 7. Durability | ONTAP 产品支持多种 RAID、HA 与复制配置；不能从 WAFL 单篇论文推导所有型号的 EC / replica 参数。 |
| 8. Consistency | snapshot 是指定时点的状态；应用一致性需要应用/主机协调。该资料不足以推断数据路径是否使用 Raft [N2]。 |
| 9. LocalStore | WAFL 管理数据、metadata 与一致性点；具体磁盘、缓存、日志和介质组合依版本而异 [N1] [N2]。 |
| 10. Network | NAS、SAN、S3 是对外协议；存储集群内部是否使用 RDMA 不能由前端协议直接推出 [N3]。 |
| 11. GC | snapshot 保留引用会影响旧块何时可释放；具体 block reclamation 算法未在本次核对材料中完整披露 [N2]。 |
| 12. 上层 | NFS/SMB、SAN 与 S3；S3 NAS bucket 可以提供文件/对象多协议访问，但不同访问模式和特性存在约束 [N3] [N4]。 |
| 13. 覆盖写 | 由文件系统、块设备和 WAFL 相关路径共同处理；本次资料不足以准确描述所有工作负载的更新状态机。 |
| 14. namespace | NAS 文件目录与 S3 bucket/object 是不同协议语义；S3 NAS bucket 可以映射已有文件空间 [N4]。 |
| 15. 借鉴 | 将快照引用和空间回收联动；分清协议兼容与内部统一；以一致性点和故障恢复检验更新。 |
| 16. 原始资料 | [N1] 原始 WAFL 论文；[N2]–[N4] NetApp 文档。 |

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 为快照建立引用模型：数据何时成为历史版本、何时可被删除，必须与 GC 共用判断依据。
2. 对“对象接口与文件目录访问同一数据”先定义权限、重命名和可见性，再决定映射关系。
3. 不把某种本地 COW/redirect-write 直接等同于跨节点一致性协议。

## 一手资料

- [N1] Hitz、Lau、Malcolm，*File System Design for an NFS File Server Appliance*，USENIX 1994；链接为滑铁卢大学保存的 NetApp TR 3002、1995 修订版原文。
- [N2] NetApp，ONTAP Snapshot 技术说明。
- [N3] NetApp，ONTAP NAS / SAN / S3 统一访问说明。
- [N4] NetApp，S3 NAS bucket 多协议访问。

[N1]: https://rcs.uwaterloo.ca/papers/wafl.pdf
[N2]: https://docs.netapp.com/us-en/ontap/concepts/snapshot-copies-concept.html
[N3]: https://docs.netapp.com/us-en/ontap-apps-dbs/vmware/vmware-vsphere-unified.html
[N4]: https://docs.netapp.com/us-en/ontap/s3-multiprotocol/index.html
