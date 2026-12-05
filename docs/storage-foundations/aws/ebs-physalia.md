# AWS EBS：数据副本与 Physalia 配置控制面

适用范围：NSDI'20 Physalia 论文中的 EBS 简化模型 [E1]，以及当前 EBS 官方产品说明 [E2]。不能把 2020 模型外推为当前所有实例、硬件与卷类型的内部实现。

| 维度 | 已公开结论、边界与证据 |
|---|---|
| 1. 公司 / 系统 | EBS 网络块存储；Physalia 是论文中的复制配置 master [E1]。 |
| 2. 抽象 | 用户侧 volume；论文区分 primary、replica 与持有配置的 Physalia [E1] 图 1。 |
| 3. 单元 | volume 用户接口为块设备；内部 chunk/extent 大小与最大值未在论文中完整披露。 |
| 4. 写语义 | volume 支持块读写；论文简化模型中数据由 client→primary→replica [E1] §2。 |
| 5. Placement | Physalia 利用数据中心拓扑将所需配置放到接近相应客户端的 cell；EBS 数据副本的完整 placement 算法未披露 [E1]。 |
| 6. 位置元数据 | Physalia 保存副本链和重配置所需配置；不能把它视为用户数据的 bulk-data store [E1]。 |
| 7. Durability | EBS 官方说明卷在同一 Availability Zone 内自动复制；论文说明 chain replication 简化模型 [E1] [E2]。 |
| 8. Consistency | 论文中 Physalia 使用共识状态机维护配置及重配置；正常数据复制不需每次请求配置 master [E1] §2–3。 |
| 9. LocalStore | storage server 的本地数据布局、KV 引擎与 GC 未在 Physalia 论文中完整披露。 |
| 10. Network | EBS 是网络块存储，论文区分高带宽数据复制与低带宽配置请求；TCP/RDMA 具体实现未披露 [E1] 图 1。 |
| 11. GC | 在线 volume 的 segment 清理与磁盘回收机制未在所核资料中披露；snapshot 生命周期另属另一能力。 |
| 12. 上层 | EC2 等实例连接 EBS volume；snapshot 可复制到 S3，但这不说明在线数据面就是 S3 [E2]。 |
| 13. 覆盖写 | 面向客户端为可更新的块卷；真实 storage node 的映射/覆盖机制未在所核论文中披露。 |
| 14. namespace | volume 与实例关联以及副本配置由控制面管理；无证据据此推断同 S3 bucket namespace。 |
| 15. 借鉴 | 配置控制面与数据 plane 分开；按卷限制故障爆炸半径；重配置安全条件单独验证。 |
| 16. 原始资料 | [E1] Physalia；[E2] EBS 产品文档。 |

## 对 OmniChunkStore 的三个启发（设计讨论）

1. 数据复制可以在已知配置内继续运行，同时把故障时的配置重协商设计成独立路径。
2. 控制面分片需要考虑故障相关性和每个客户端实际依赖的元数据范围。
3. 配置切换时证明旧 primary 的 fencing，避免脑裂和旧链继续确认写入。

## 一手资料

- [E1] Brooker、Chen、Ping，*Millions of Tiny Databases*，NSDI 2020，§2–4、图 1。
- [E2] AWS，Amazon EBS Volume Features and Benefits。

[E1]: https://www.usenix.org/system/files/nsdi20-paper-brooker.pdf
[E2]: https://docs.aws.amazon.com/ebs/latest/userguide/EBSFeatures.html
