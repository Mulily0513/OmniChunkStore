# JuiceFS Immutable / RADOS 重新对照（2026-10-08 10:36）

## 当前结论

**尚未全面超过 RADOS。** 本轮三次中位数中，大文件写入 Omni 高约 14.4%，
Put 平均耗时低约 4.1%；大文件读、小文件及 Get 仍有明确差距。三次样本及
开发机噪声不足以认证统计显著性，不能用单轮最好值或此前最慢的 RADOS 宣称获胜。

## 冻结版本与配置

实际通过 `make performance`、`make performance-rados` 交替执行三组。
六轮均有 `juicefs-bench.success`、`[test] all suites passed`，每轮清理
临时项目后才启动下一轮；无并行压测、镜像下载或重建。

ChunkServer SHA-256：
`03ac0f485095864519e7ebe294341144245af44654b6d71c186695a8362609df`。
这是复用 Prometheus 指标句柄、补充分大小阶段指标后的版本，未改变
Immutable 全固定副本持久化 ACK、数据和元数据屏障、SHA-256 校验和墓碑。
本表不混用先前 `f51...` 的三轮数值，也不是新旧版本的因果 A/B 实验。

共同配置：3 MON、3 OSD、1 Redis、1 JuiceFS 客户端，8 PG、3 副本；
4 threads，每线程 256 MiB 大文件和 1000 个 128 KiB 小文件；bench block
1 MiB、format block 4 MiB、compression none、cache-size 0。Omni 每 OSD
24 GiB 稀疏设备、1 Reactor、SDK 每 OSD 4 连接。关闭 SDK 诊断和 CPU profiling。
运行命令额外显式设定 `OMNISTORE_TEST_BUILD=0`、`OMNISTORE_TEST_BUILD_IMAGES=0`
及上述负载变量，以复用同一编译产物和现有镜像。

| 顺序 | Immutable run-id | RADOS run-id |
| --- | --- | --- |
| 1 | 20261008-103605-46388 | 20261008-103737-47514 |
| 2 | 20261008-103841-47943 | 20261008-104017-49090 |
| 3 | 20261008-104111-49518 | 20261008-104246-50652 |

## 三轮中位数

吞吐越高越好，ms/op 越低越好；耗时是 bench 均值，不是 P99。

| 测试项 | Omni Immutable | Ceph RADOS | 本轮差距 |
| --- | ---: | ---: | --- |
| 大文件写 MiB/s | 317.02 | 277.17 | Omni 吞吐 1.14× |
| 大文件读 MiB/s | 1326.58 | 2308.86 | RADOS 吞吐 1.74× |
| 小文件写 files/s | 336.9 | 524.2 | RADOS 吞吐 1.56× |
| 小文件读 files/s | 1698.1 | 2311.7 | RADOS 吞吐 1.36× |
| Stat files/s | 15577.6 | 27989.9 | RADOS 吞吐 1.80× |
| FUSE ms/op | 0.77 | 0.60 | Omni 耗时 1.28×，操作数略有差异 |
| Update meta ms/op | 0.66 | 0.51 | Omni 耗时 1.29×，操作数略有差异 |
| Put object ms/op | 20.84 | 21.74 | Omni 耗时低约 4.1% |
| Get object ms/op | 4.11 | 2.44 | Omni 耗时 1.68× |
| Delete object ms/op | 2.41 | 5.36 | 操作数不等，仅诊断参考，不判胜负 |
| Cache 写/读 | 0 operations | 0 operations | 未测试，不排名 |

所有 Put/Get 分别为 4256/4260 次。Omni Update meta 为 16043/16044/16044，
RADOS 为 16043/16043/16043。Omni Delete 为 4256/4256/4256，RADOS 为
3767/4254/4125，不能据此宣称同等删除工作量下胜出。

| 项目 | Omni 三轮原始值 | RADOS 三轮原始值 |
| --- | --- | --- |
| Write big file MiB/s | 317.02 / 339.27 / 292.32 | 302.51 / 277.17 / 222.57 |
| Read big file MiB/s | 1403.97 / 1326.58 / 1280.93 | 2153.99 / 2371.26 / 2308.86 |
| Write small file files/s | 357.9 / 336.9 / 317.2 | 557.0 / 503.8 / 524.2 |
| Read small file files/s | 1723.9 / 1698.1 / 1609.1 | 2522.6 / 1945.4 / 2311.7 |
| Stat files/s | 15577.6 / 12357.6 / 15844.4 | 27777.1 / 27989.9 / 28233.3 |
| FUSE ms/op | 0.73 / 0.77 / 0.81 | 0.53 / 0.60 / 0.64 |
| Update meta ms/op | 0.72 / 0.66 / 0.66 | 0.47 / 0.51 / 0.54 |
| Put object ms/op | 20.84 / 20.82 / 23.37 | 19.55 / 21.74 / 25.67 |
| Get object ms/op | 3.92 / 4.11 / 4.22 | 2.84 / 2.44 / 2.28 |
| Delete object ms/op | 2.39 / 2.41 / 2.91 | 6.70 / 2.73 / 5.36 |

## 定位依据与限制

第一轮 Omni 分大小指标的三 OSD `sum/count` 汇总：4 MiB 的 data_write
约 30.934 ms、data_flush 约 29.604 ms、read backend_io 约 14.212 ms；
小对象分别约 0.532/1.819/0.365 ms。均包含排队和回调完成等待，不是纯
设备服务时间，不可将嵌套阶段相加，也不足以认定具体内核瓶颈。新指标
已进入每次 `performance-summary.txt` 的 object-stage 分大小/结果摘要。

同版本真实 SIGKILL、网络隔离和 ENOSPC 后原卷重启验证均已通过，详情见
[指标与恢复记录](immutable-metrics-handles-20261008.md)。4 GiB 设备被额外
写满的失败轮次保留记录、未计为通过。此处 benchmark 通过不替代恢复测试，
也不代表全量 unit/integration、永久丢盘或 VM 断电矩阵已完成。

与之前基线相同的比较限制：当前 Ceph 为 AMD64 仿真的 Pacific 16.2.15
FileStore，Omni 为原生 ARM64 SPDK io_uring；同一个 Docker Desktop VM，
不是三台物理机。两侧 JuiceFS 客户端均 ARM64，容器拓扑相同，但未统一
进程 CPU/内存配额；保留了六个原有用户后台容器。未清宿主页缓存，
cache-size 0 不代表 Ceph/内核无缓存，不能标成冷读或生产环境公平认证。
Ceph size=3/min_size=2 与 Omni 全部固定副本 ACK 的故障可用性契约不同。
Stat、FUSE、Update meta 还包含 JuiceFS/Redis/调度影响，并非后端独立指标。

对照完成后的 [Flush 派发实验](immutable-flush-dispatch-experiment-20261008.md)
没有显示端到端收益，已撤回并重编译恢复本表同一 `03ac...` hash；候选
数据不混入本表。下一步继续依据分大小 I/O/Flush 指标调查，不删除持久化屏障。

六轮临时容器、网络及数据卷均已清理。结束时宿主约 103 GiB 可用，
BuildKit 约 3.338 GB、镜像 33 个；只剩六个原有用户运行容器。
