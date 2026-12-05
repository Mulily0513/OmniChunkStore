# Immutable TCP 响应序列化实验（2026-10-09）

## 目标和边界

针对仍落后的大文件读取，先测量，再尝试消除 SPDK Reactor 上的响应序列化。
不取消完整 SHA-256，不更改 data Flush、PREPARED/PUBLISHED 元数据屏障、
全固定副本 durable ACK、墓碑及 ID 不复用语义。不是用扩大连接数代替优化。

本轮之前的独立读池实验已撤回，见
[读池实验记录](immutable-sdk-read-pool-20261008.md)。最新完成的正式三组
Omni/RADOS 对照见 [11:41 对照](juicefs-benchmark-comparison-20261008-1141.md)，
不能把下面开启 SDK metrics/pprof 的诊断轮次混入它。

## 实际诊断证据

运行 `20261008-121236-89479` 已通过完整 JuiceFS bench，success marker 和
all suites passed 都存在，临时集群已清理。ChunkServer SHA-256：
`5b09e66536f66b325d137f3bad02b6111c1472523700dbbf41e0b80b25273c41`。
它相对 a84d 只补观测：Immutable 读取 allocation/checksum/copy 分大小，
TCP 增加 native Protobuf response_serialize 计时；行为未变。

配置：8 PG / 3 副本 / 每 OSD 1 Reactor / SDK 共享 4 连接，4 threads，
每线程 256 MiB 大文件和 1000 个 128 KiB 小文件，bench block 1 MiB、
format block 4 MiB、cache-size 0、compression none、24 GiB/OSD。
SDK metrics、30 秒 Go pprof 及原生 SPDK before/after 快照开启。

三 OSD 按 sum/count 汇总，单位 ms，均为完成等待，不是纯设备服务时间：

| 服务端读取阶段 | 小对象均值 / 次数 | 大对象均值 / 次数 |
| --- | ---: | ---: |
| backend_io | 0.396063 / 4001 | 6.794554 / 260 |
| buffer_allocate | 0.001028 / 4001 | 0.003808 / 260 |
| checksum | 0.063303 / 4001 | 3.022650 / 260 |
| response_copy | 0.009321 / 4005 | 1.044215 / 256 |
| TCP response_serialize | 0.006038 / 4231 | 1.170405 / 252 |

前两列的大小含义不同，不能按同一批请求直接相加：checksum/allocation
使用完整存储对象大小，copy 使用返回 range 大小；泛用 TCP 层使用编码后
Protobuf body 大小，因此完整 4 MiB 响应在 gt_4m，较短响应在 le_4m。
TCP 小响应还包含控制返回，4231 不是纯小对象读次数。range / format 探测
也导致 260、256、252 不同，原始 count 不掩盖。

SDK 4 MiB 请求 256 次：pool_wait 20.806383 ms、header_read 18.089737 ms、
body_read 5.677315 ms、response_read 23.817439 ms、unmarshal 3.188573 ms。
小请求 4004 次：pool_wait 0.003629 ms、header_read 0.775405 ms、
body_read 0.061842 ms、unmarshal 0.036687 ms。
header 包括服务端排队和工作，不能解释成网络 RTT；父子阶段有重叠。

诊断 bench：大写/大读 336.75/1081.99 MiB/s，小写/小读 345.3/1640.4
files/s，Stat 16270.4 files/s，FUSE/meta 0.73/0.68 ms，Put/Get/Delete
20.29/3.95/1.60 ms；4256/4260/4256 次。该轮明显慢于此前部分样本，
如实保留，不据单轮噪声认定新增计时导致了全部退化。

## 已撤回的性能候选

只改 TCP 发送职责：`response_closure::Run()` 仍表示业务完成，捕获 controller
失败状态，将独占拥有的 Protobuf Message 移交现有连接 writer 队列，再释放
request/controller/closure。已有 writer 使用同一 ByteSizeLong / AppendToString
和原帧头构造、检查原 64 MiB body 上限，然后发送。没有新线程池或序列化器。
发送不提前于业务 Done，所以写入 ACK 仍位于原 durable barrier 之后。

队列保存 Message 所有权，关闭连接时拒绝新任务并释放它们；writer 负责队列
里的响应直至序列化或关闭。不能让 response 指针悬空，也不允许服务在 Done
之后继续访问响应，这是原 Protobuf Service 的异步完成契约。
实验中的 `response_queue_wait` 从 Done 入队到 writer 出队（在序列化之前），
`response_serialize` 测 native 序列化，`response_send` 在序列化后开始。

该性能候选已撤回，当前恢复业务完成线程中的原生 Protobuf 序列化，队列仍
保存原来的字符串帧。当前 queue_wait 从序列化后入队开始，不含序列化时间。
只保留阶段观测和下面独立验证的关闭竞态修复。

## 验证状态

新增真实 loopback TCP + 原生生成 Service/Message 测试，覆盖异步乱序完成、
4 MiB 二进制/空响应、业务错误、未知方法、非法 Protobuf、controller 失败、
超长响应、错误后连接可继续工作、断开/stop 后在途 Done 的所有权释放。
仅 stub SPDK affinity 与指标 hook，不模拟 socket、帧或 Protobuf。
最终用例不要求序列化线程迁移；该实验断言已随性能候选撤回。

### 关闭竞态：已定位并修正

首次单轮通过后，重复测试出现 15/30 秒超时。临时诊断确认停在
`server.stop()`，未返回到在途 Done；`/proc/<pid>/task/*/wchan` 中只剩两个
线程，均为 futex_wait_queue。原有服务关闭和 socket reader 退出路径都可
调用同一个 `connection_state::stop()`，同时检查 joinable 并 join 同一 writer，
违反 std::thread 的并发 join 约束。该 stop 结构原先就存在，不是业务存储
恢复协议问题；不能因为首轮通过就忽略重复用例的失败。

用连接级 stop_mutex 串行化关闭/join，不在数据热路径加锁；停止 writer 后
在 write_mutex 下释放剩余响应队列。修复后实际重复 10 次通过，再用
AddressSanitizer + UndefinedBehaviorSanitizer（detect_leaks=1）运行通过。
测试加入 make unit，但本轮只跑定向用例，尚未声称全量 unit 已完成。

候选 SHA-256：
`278fb814ecbbf63080c21e3003037d324030b8039b4691e6b3c6d2e870363ba3`。
它包含 writer 序列化和关闭修复，不把两项组合的端到端结果当作独立因果
证明。第一版 d8a9 单轮通过但重复关闭会超时，已被修正版替代，不参与比较。

## 冻结二进制 A/B/B/A 结果

四轮均有 success marker、all suites passed，临时集群均已清理。A 为 5b09，
B 为 278f；SDK metrics/pprof 关闭，原生 SPDK 快照开启，其他配置不变。

| 项目 | A1 | B1 | B2 | A2 |
| --- | ---: | ---: | ---: | ---: |
| 运行 ID | 20261009-135913-91791 | 20261009-140101-93228 | 20261009-140245-94545 | 20261009-140427-95811 |
| 大写 MiB/s | 143.09 | 250.20 | 287.88 | 323.68 |
| 大读 MiB/s | 896.27 | 1249.19 | 1034.40 | 1105.01 |
| 小写 files/s | 272.1 | 279.8 | 393.1 | 360.5 |
| 小读 files/s | 1547.1 | 1537.2 | 1082.8 | 1485.5 |
| Stat files/s | 16058.6 | 14715.2 | 12421.0 | 15430.7 |
| FUSE ms/op | 1.01 | 0.87 | 0.72 | 0.72 |
| 元数据 ms/op | 0.69 | 0.73 | 0.64 | 0.67 |
| Put ms/op | 41.99 | 26.92 | 21.70 | 20.53 |
| Get ms/op | 3.70 | 2.55 | 3.46 | 3.52 |
| Delete ms/op | 2.56 | 1.98 | 1.90 | 1.69 |

Put/Get/Delete 每轮 4256/4260/4256 次；Meta 为 16044/16044/16043/16043，
FUSE 为 81187/81189/80871/80896。cache-size 0，不存在独立 Cache 读写成绩。

| 大对象阶段均值 ms | A1 | B1 | B2 | A2 |
| --- | ---: | ---: | ---: | ---: |
| backend_io（260 次） | 8.442888 | 6.136942 | 6.034154 | 8.819604 |
| buffer_allocate（260 次） | 0.004854 | 0.003615 | 0.005281 | 0.002804 |
| checksum（260 次） | 3.065896 | 2.388246 | 3.234962 | 3.060946 |
| response_copy（256 次） | 1.658230 | 0.702035 | 0.896293 | 0.876492 |
| TCP response_serialize（gt_4m，252 次） | 1.554702 | 0.585810 | 0.764079 | 0.742631 |

B 大读均值比 A 高约 14.1%，但小读均值低约 13.6%，Stat 低约 13.8%。
大写随时间从 143 增至 324 MiB/s，不能把这种顺序变化解释成 offload 收益。
宿主机观测到 load 12.06/9.64/6.68、约 7.24 GiB 已用 swap，且有其他应用
占用 CPU；这是混杂因素，不是已证明的性能根因。未采集 C++ perf，不能声称
已用火焰图证明归因。端到端没有稳定的全面收益，因此撤回线程职责调整。

## 最终保留版本验证

最终 ChunkServer SHA-256：
`8d2890893ec04269c59e6e31d114569f796c7cfb61375b99b91b3d0c348d8826`。
保留关闭串行化、停止后清理队列、阶段计时；不保留 writer 序列化实验。

最终真实 TCP 用例另加入小接收缓冲慢客户端：发送三个 4 MiB 响应，接收端
只读头不读 body，使 writer 遭遇背压，再 stop，验证阻塞发送能解除、队列能
释放；主连接同时保留 stop 后才 Done 的请求。最终重复 10 次通过，随后
ASAN + UBSAN + detect_leaks=1 通过。没有把它冒充完整故障恢复或全量集成测试。
