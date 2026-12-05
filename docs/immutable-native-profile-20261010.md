# Immutable 原生 CPU / Go / SDK 联合诊断（2026-10-10）

## 采集条件和边界

ChunkServer 原始基线 `16f37596b7d7a1fe09e478bfea82555eb4c6abeeb9b8b4223be0afe95e150222`；
固定 JuiceFS `55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`。
8 PG / 3 副本 / 1 Reactor 每 OSD / 4 SDK 连接每 OSD / 4 bench threads；
每线程大文件 512 MiB、小文件 1000 个 128 KiB，24 GiB OSD 稀疏设备。
JuiceFS block cache 0，未清宿主页缓存，Immutable 数据路径不经过 Multi-Raft。

Go profile 60 秒，覆盖整轮 bench；同时开启 SDK Prometheus 指标。
Linux perf 用 `cpu-clock`、99 Hz、DWARF 8192 字节栈、三个真实 OSD PID，
在 bench 启动后采样 20 秒。它包含 Reactor 忙轮询，不能把所有 CPU 占比
视为请求处理占比，不能用采样轮次与无采样 RADOS 数字直接排名。

复用原有 perf 脚本，补可选 PERF_BIN/PERF_EVENT/PERF_CALL_GRAPH、参数范围和
原生 perf report；没有自制 profiler。Docker VM 无需硬件 PMU，也未改 sysctl。
Ubuntu 官方 linux-tools 临时安装容器已删除；perf 二进制及必要动态库约 21 MiB
保存在忽略的 tests/results/native-perf-package，避免后续重复下载。
首个安装容器因没有 rg 而在工具就绪后退出，已改用实际包路径复制工具；未反复安装。

## 无效的放大样本及容量原因

`20261010-180659-46470` 把小文件增至每线程 2000 个，遭遇真实 OSD ENOSPC。
当前 object_store/write_unpublished 复用 4 MiB 的预创建 blob，128 KiB 对象
也占 4 个 1 MiB cluster；8000 个小对象预分配约 31.25 GiB，再加 2 GiB
大文件，超过每 OSD 24 GiB。三副本使每个 OSD 都需要该容量，不可除以三。
宿主当时仍剩约 89 GiB；这是 BlobStore 可分配容量耗尽，不是 macOS 写满。

没有调低持久化要求或绕过 ENOSPC。终止 benchmark 后 FUSE 清理仍等待失败
写入，最终停止本轮一次性 JuiceFS 容器，runner 以 137 失败并完成限定项目
的诊断/删卷。该轮不计性能结果；其 perf 样本包含容量失败后的空转，不能用
来证明健康请求的瓶颈。完整错误日志、profile、无 success marker 均保留。

这揭示小对象预分配放大（128 KiB 时约 32 倍），不意味着数据错写；是否调整
Immutable 分配大小需要独立验证 SPDK resize、PREPARED 持久化和重启语义，
本次未修改分配或磁盘格式。

## 健康基线证据

`20261010-181225-50962` 回到每线程 1000 个小文件，完整 bench 成功并清理。
perf 6202 samples、lost 0；约 20.48% sampled CPU 在 __kernel_clock_gettime，
调用栈指向 monitor::client::core_poller_handler 的 system_clock::now。
Monitor mon_core poller 原来 period=0，每次数据面循环都检查控制面队列和时钟。

SDK 128 KiB 读取 4004 次的均值（包含格式化/探测，非纯独立读压测）：

| 阶段 | ms |
| --- | ---: |
| pool_wait | 0.006248 |
| request_marshal | 0.000836 |
| request_write | 0.024499 |
| response_header_read | 0.626275 |
| response_body_read | 0.044793 |
| response_unmarshal | 0.023596 |

主要等响应头，不是连接池准入；response_read 已包含 header/body，不能重复相加。
Go profile 总 CPU samples 15.10 秒，Syscall6 flat 46.89%、memmove 12.12%。
它混合 FUSE、Redis、SDK 和内核 I/O，不能把全部 syscall 时间归于 Omni RPC，
也不能把 memcpy 全归于解码。需要结合调用树和各阶段指标再做局部调整。

## 候选：控制面定时 poller

仅把 mon_core 改为 SPDK 原生 1000 us 定时 poller。没有改工作线程、协议、
校验、数据写入、Flush/fdatasync、副本 ACK、墓碑或 ID 不复用。
3 秒 ClusterMap 周期、9 秒 stale 阈值不变；控制请求 admission/completion
增加至多约 1 ms 调度等待（不含 Reactor 本身被阻塞时的等待）。
固定候选 `b085ad059ad336293404d738ee7e39bdd2c8352f6b49020515052e8c910b847d`。
test_monitor_reconnect 与 test_immutable 已成功；前者测试 gRPC worker 重连，
不单独证明 SPDK 定时调度或集群故障恢复。

同参数诊断 `20261010-181729-53164`：perf 6194 samples、lost 0，系统时钟
和 monitor 空队列轮询均不再进入 0.5% flat threshold 的排名；样本转向原生
thread_poll / ring_dequeue / ticks。SPDK 仍主动轮询，OSD 仍可能接近 100% CPU，
不能据此宣称释放整颗核或整体吞吐提高 20%。

| 诊断 bench（不能用于 RADOS 排名） | 原始基线 | 1 ms 定时候选 |
| --- | ---: | ---: |
| 大文件写 MiB/s | 407.09 | 422.56 |
| 大文件读 MiB/s | 1679.92 | 1747.25 |
| 小文件写 files/s | 370.3 | 360.8 |
| 小文件读 files/s | 2241.5 | 1950.7 |
| Stat files/s | 15632.4 | 19014.0 |

去除控制面忙检查的直接证据成立；单轮诊断数据不足以证明端到端稳定提速。
## 无 profiler 的候选 / 基线 / 候选复测

使用同一固定 JuiceFS、同一 512 MiB/1000 个小文件参数，关闭 pprof、perf 和
SDK metrics；三个完整 bench 都成功，有 success marker，且前一套集群删卷后
才启动后一套。此前临时 perf sampler 容器也已停止删除，不参与普通比较。

| 项目 | B1 182029-55118 | A 182200-56239 | B2 182324-57238 |
| --- | ---: | ---: | ---: |
| 大文件写 MiB/s | 443.37 | 459.30 | 391.73 |
| 大文件读 MiB/s | 1781.18 | 1646.41 | 1944.43 |
| 小文件写 files/s | 406.5 | 513.9 | 534.3 |
| 小文件读 files/s | 2485.8 | 2572.8 | 2566.7 |
| Stat files/s | 19424.4 | 16802.2 | 22459.0 |
| Get ms/op | 3.82 | 3.90 | 3.25 |

目录均以 tests/results/20261010- 开头。B 两轮平均大读 1862.805 MiB/s，
比相邻 A 高 13.1%，两轮均高于 A；小读平均 2526.25，比 A 低 1.8%。
大写平均 417.55，比 A 低 9.1%；小写平均 470.4，比 A 低 8.5%。
因此只确认控制面空转开销被消除、此组大读观察值更高，不宣称所有阶段稳定
提速，更不能拿 512 MiB 样本对旧 256 MiB RADOS 样本拼接排名。

## 当前候选的真实恢复门禁

`make integration-omnistore` 在 24 GiB 主集群配置下退出 0：

- `20261010-182752-59044`：8 PG Mutable 基础 SDK CRUD、2 PG Immutable
  合约、停止必需 follower 时拒绝成功 ACK、三 OSD 全部 SIGKILL 后重开，
  数据/范围读/4 MiB ReadChunkInto 所有权及墓碑恢复均通过。
- `20261010-183007-59743`：专用 1 GiB 设备确实 ENOSPC，安全拒绝新写，
  三 OSD 崩溃重开后全部 236 个 durable ACK 和墓碑恢复通过。
- `omnistorage-startup-20261010-183113-59039`：双 Reactor mkfs，真实 iobuf
  耗尽按预期退出，两个 shard 同设备重开和关闭通过。

运行时还通过原生 thread_get_pollers 确认 mon_core 在 timed_pollers 中，
period_ticks=24000（与本环境 24 MHz tick 对应 1 ms），不是只修改源码注释。
后续保存该 RPC JSON 时集群已被正常清理，查询失败产生的空文件已移除；
不将它们作为保存的证据。有效运行时值见本轮工具输出。

所有本轮临时测试集群、安装/采样容器及其私有卷已清理。保留六个用户容器，
宿主可用约 97 GiB；无镜像拉取/重建、无全局 prune、未删共享缓存。
完整 JuiceFS 集成及完整故障矩阵本轮未执行，未达到全面超过 RADOS。

后续相同 512 MiB 参数的 RADOS / 当前候选配对均成功且已清理；完整表格、
原始日志和对比限制见 [18:33 成对对照](juicefs-benchmark-comparison-20261010-1833.md)。
本轮大文件写 Omni 263.62 / RADOS 158.81 MiB/s，大文件读 1707.89 / 1972.48
MiB/s，小文件读 1425.6 / 2658.2 files/s；仍不能宣称全面超过。

首次门禁启动 `20261010-182535-58381` 错误设置 4 GiB OSD，却创建 8 个
Mutable PG；rolling_blob::huge_blob_size 为 1 GiB，日志预分配造成真实
ENOSPC，仅 2/8 PG active。尚未进入 SDK 测试，不是定时 poller 的恢复失败。
终止该轮 readiness 容器，runner 137 失败并完成诊断/删卷；改为 24 GiB
稀疏设备从全新集群重跑并通过上述门禁，未更改产品代码或把失败轮次记成通过。
