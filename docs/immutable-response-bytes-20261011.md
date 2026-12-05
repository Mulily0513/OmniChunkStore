# Immutable 原生 Protobuf 响应缓冲区试验

## 假设与范围

40 秒纯读取采样 `20261011-162331-65241` 中，4 MiB 读取的
DMA → `read_reply.data` 字符串复制均值约 481 μs。序列化已经使用原生
Protobuf aliasing，不能把 TCP 内核复制或 SHA 的时间算成序列化复制。

本候选只减少前述 DMA → 字符串复制，不移除 SHA、不改变读取范围、对象状态、
RPC wire schema 或 ACK/Flush 规则；不宣称能够消除 `sendmsg` 内核复制。

当前构建使用 Protobuf 3.12.4。
[官方 Cord bytes 支持](https://protobuf.dev/reference/cpp/cpp-generated/#singular-bytes-fields-with-cord-support)
从 v23 才加入，因此本轮不升级整个 Protobuf/gRPC 依赖栈，也不手写解析器。
继续调用原生 `WireFormatLite` 和 `CodedOutputStream` 编码 bytes tag/length，
原生 Message 编码其余字段和 unknown fields，再由现有分段输出发送。

## 生命周期

- 第一版只对 TCP Immutable 返回范围至少 64 KiB 的成功读取移交缓冲区；
  第二版收窄为至少 1 MiB（见下文）。
- 完整对象读取、PUBLISHED 检查和完整对象 SHA 验证均先完成。
- 标准库 shared_ptr 通过 aliasing constructor 持有原始 DMA 分配与偏移视图；
  queued frame 直到发送结束、发送失败或队列被丢弃后才释放。
- RDMA、其他控制器、直接 PG 调用、短响应仍使用生成 Message 的字符串字段。
- 原始 DMA 通过 SPDK 自带 `spdk_free`（当前 env_dpdk 实现调用 `rte_free`）释放；
  RPC writer/队列停止并释放后，OSD 才执行 storage_fini/env teardown。
- 没有引入本地缓存、异步 ACK、SHA 跳过或一致性降级。

## 验证记录

原生 `test_protobuf_frame`、`test_tcp_server`、`test_immutable` 均退出 0。
前两项另用 ASan/UBSan 和 leak detection 编译运行，均退出 0。
覆盖 tag/length 边界、4 MiB、非零偏移视图、unknown fields、原生解码结果、
非法字段拒绝、已有字段拒绝、重复 attachment 拒绝、慢客户端排队、
超限响应、控制器失败、断连、停止服务与停止后 completion，检查只释放一次。

候选二进制 `build/bin/chunkserver-byteview-candidate` SHA-256：
`ffee5b38354cc1f53e5c96e4ed31152de878134250e88b4ca9f8d7dee213adff`。
对照 `build/bin/chunkserver-ocf-64k-candidate` SHA-256：
`87fa23d0dd4137abf4b9c633a8bbe1e4aa9dab4ee1a5c6b10a00c7d66bab0075`。
客户端均固定为 `juicefs-native-decode-candidate`（55e84a…），不混用 VT 候选。

本轮沿用前一组 8 PG、三副本、单 Reactor/OSD、4 SDK 连接/OSD、
4 bench 线程、每线程 512 MiB 大文件与 1000 × 128 KiB 小文件，
JuiceFS cache=0、OCF wt=512 MiB/OSD、64 KiB cache line。
OCF 仍是 opt-in；不是产品默认配置。每轮使用全新私有卷，完成后清理。
性能轮关闭 perf/pprof/SDK metrics，保留已有集群采样。

## 第一版交替六轮：未验收

| 轮次 | run | 大写 MiB/s | 大读 MiB/s | 小写 files/s | 小读 files/s | Put ms/op | Get ms/op |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| B1 | 20261011-174317-82819 | 354.81 | 1824.34 | 512.7 | 2633.0 | 29.24 | 2.84 |
| A1 | 20261011-174440-83792 | 387.98 | 1801.48 | 490.1 | 2558.8 | 27.26 | 3.32 |
| B2 | 20261011-174600-84731 | 389.17 | 2040.84 | 410.0 | 2369.9 | 28.39 | 3.42 |
| A2 | 20261011-174724-85742 | 361.87 | 1909.74 | 491.2 | 2699.0 | 28.90 | 3.16 |
| B3 | 20261011-175048-86804 | 364.07 | 2131.19 | 389.7 | 2284.2 | 30.35 | 2.30 |
| A3 | 20261011-175216-87828 | 371.29 | 1715.61 | 501.5 | 2593.0 | 28.10 | 3.86 |

B/A 中位数：大读 2040.84/1801.48（+13.3%），小读
2369.9/2593.0（-8.6%），小写 410.0/491.2（-16.5%）。所有轮次
正常退出、有 success marker，并完成私有卷清理。不能只选择 B3 的大读成绩宣布成功。

4 MiB 阶段观测每轮含 512 次完整响应：B1/B2 ownership handoff 均值
7.82/5.45 μs；A1/A2 response_copy 均值 581.93/528.14 μs。
128 KiB 等小响应 B1/B2 handoff 约 0.29/0.35 μs，对照 copy 约
6.69/6.47 μs。虽然消除了复制，但端到端小文件测试没有因此稳定提升。
这不是可以掩盖的回归，也不能仅凭这些全流程数据断言小写变慢必由读路径引起。

每轮 8 个 PG 的 Primary 数量均为 3/3/2 的某种排列，没有发现严重的
Primary 数量失衡，但具体 PG → OSD 映射仍随新集群变化。
真实 `/proc/<pid>/task/*/status` 检查确认 TCP accept/tx/rx 线程允许 CPU
0–10，主 Reactor 绑定对应核；并非所有网络线程误绑核 0。

## 第二版：只移交至少 1 MiB 的返回范围

第一版源代码保存在忽略目录的 `tests/results/read-diagnosis/byteview-all-source.tar.gz`，
未作为最终优化验收。第二版把 threshold 提高到 1 MiB，并且只在实际尝试移交时
才创建 shared_ptr；小响应与校验失败保留原来的分配/复制/释放路径。

第二版 SHA-256：
`0f80b03471a412ba61fd27bd68f0bc9b713fa391149df3ad9bd0dbc9a5bdfded`。
| 轮次 | run | 大写 MiB/s | 大读 MiB/s | 小写 files/s | 小读 files/s | Put ms/op | Get ms/op |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| C1 | 20261011-175610-89088 | 390.71 | 2042.72 | 480.7 | 2769.2 | 27.12 | 2.95 |
| A4 | 20261011-175734-90046 | 400.72 | 2085.69 | 437.4 | 2860.3 | 27.28 | 2.69 |
| C2 | 20261011-175856-90986 | 376.48 | 1672.17 | 470.8 | 2414.5 | 28.32 | 2.50 |
| A5 | 20261011-180018-91935 | 325.23 | 1904.03 | 395.9 | 2808.4 | 33.23 | 3.47 |
| C3 | 20261011-180140-92887 | 380.97 | 1955.93 | 493.4 | 2515.6 | 27.73 | 2.58 |
| A6 | 20261011-180307-94143 | 350.74 | 1805.84 | 453.8 | 2544.4 | 30.07 | 3.44 |

C/A 中位数：大读 +2.7%，小读 -10.4%，小写 +9.9%，Put -7.8%，Get -25%。
小响应虽然已恢复原有 read 分配/复制/释放路径，整个 RPC controller 的内存布局
尚有变化；不能据此断言下降一定来自 PG read 的数据复制，也不能把写入改善归功于
未修改的写入路径。官方大读阶段约 1 秒，因此又进行了独立长读取诊断。

## 40 秒纯读取诊断 C/A

仍用此前经过验证的 read-diagnosis 驱动，不修改 JuiceFS 核心：
4 × 512 MiB 已 fsync 的固定内容文件，4 线程 O_DIRECT、4 MiB 对齐读取，
每次验证首尾数据；测量窗不进行应用写入，native perf 和 Go pprof 均采 30 秒。
该结果有 profiler 开销、反复读取同一数据集，**不是官方 bench，也不能与
RADOS 官方 bench 的单次读取数字直接横比**。

| 版本 | run | 40 秒 MiB/s |
| --- | --- | ---: |
| C（至少 1 MiB） | 20261011-180437-95171 | 2817.53 |
| A（旧版） | 20261011-180637-95960 | 2611.19 |

本次配对 +7.9%；只有一对，不是统计显著性结论。不能拿更早的 A=2214.74
与此轮 C 相比宣布 +27%。两个项目均清理完毕，原始 perf/pprof、SPDK/SDK 指标
和 read-result.json 均保留。尚未进行本候选的真实故障恢复门禁。

## 第三版：仅大响应分配 controller 状态

把每个 TCP controller 内的 inline optional payload 状态换成 unique_ptr，
只在实际大响应移交时分配该状态，frame 接管同一个 unique_ptr，不再分配第二份。
响应数据的 shared_ptr aliasing 所有权不变，小响应也不创建 DMA shared_ptr。
这是减轻所有 RPC 的对象布局开销的假设，需要进一步对照；不声称已经证明
inline 状态是小文件下降的根因。

ARM64 实际 sizeof：原控制器基类 80 bytes、inline 候选 TCP 120 bytes、
compact TCP 88 bytes；外部 bytes 状态 32 bytes。不是每个响应都额外分配
payload 状态，只有至少 1 MiB 的移交路径才分配。

上述长窗口 native perf 均 lost=0：C 的 libc 大复制热点已不在 top 40 内，
A 的对应 `libc.so.6+0x9ac8c` 占 5.92%；C 的 socket 内核复制仍占 16.53%，
A 为 15.14%。这是不同 CPU 样本总量下的相对占比，不能把百分点差当绝对耗时差。
libcrypto/SHA 与 thread_poll 仍是热点；本改动没有消除这些开销。

第三版 native/ASan/UBSan/leak tests 均退出 0。二进制 SHA-256：
`fdd1f4e1ed36455978ce08c4c0b6c0d365a6ac7984b0743fb4a906a5230d7bcf`。

| 轮次 | run | 大写 MiB/s | 大读 MiB/s | 小写 files/s | 小读 files/s | Put ms/op | Get ms/op |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| D1 | 20261011-181148-97100 | 390.44 | 2183.66 | 471.6 | 2425.8 | 27.06 | 3.05 |
| A7 | 20261011-181313-98023 | 396.77 | 1785.32 | 482.7 | 2589.5 | 27.08 | 4.11 |
| D2 | 20261011-181437-99022 | 348.02 | 1972.50 | 391.5 | 2818.9 | 31.72 | 3.52 |
| A8 | 20261011-181605-490 | 434.64 | 1689.77 | 417.0 | 2564.0 | 25.78 | 4.42 |
| D3 | 20261011-205356-10910 | 199.30 | 1441.10 | 314.0 | 2291.6 | 52.32 | 3.53 |
| A9 | 20261011-205534-12108 | 293.16 | 1573.61 | 331.7 | 1863.9 | 37.02 | 4.41 |

六轮均正常退出、存在 success marker，且私有集群/卷已清理。原始数据摘要：
`tests/results/read-diagnosis/byteview-compact-six-rounds.json`。
第三对在 20:53 执行，与前两对并非连续时间窗，不能忽略环境随时间变化。

三轮分别取 D/A 中位数：大读 1972.50/1689.77 MiB/s（+16.7%），
小读 2425.8/2564.0 files/s（-5.4%），大写 348.02/396.77 MiB/s（-12.3%），
小写 391.5/417.0 files/s（-6.1%），Put 31.72/27.08 ms（+17.1%），
Get 3.52/4.41 ms（-20.2%）。配对大读变化分别约 +22.3%、+16.7%、-8.4%，
并非每对均改善；这是短时全流程 benchmark 的观察，不是稳定收益或回归根因证明。
不能把只读路径改动直接解释为所有写入差异的原因，也不能宣布已经全面超过 RADOS。

六轮之后又单独执行当前 D 二进制的真实副本/崩溃/容量恢复门禁，并进行新的
RADOS/D 全流程对照；性能是否验收与正确性是否通过分别记录。

## 当前 D 的真实恢复门禁

`make integration-omnistore` 于 21:00 开始，本次整体退出 0。使用冻结的
`fdd1f4…` ChunkServer、4 SDK 连接/OSD、同一 OCF opt-in 配置，关闭重建镜像
与 native build，没有混入之后的源码重编译版本。

- 主集群 `20261011-210026-13797`：测试入口默认创建 1 PG Mutable 池，
  SDK 场景另建 2 PG、三副本 Immutable 池。不是本次性能测试的 8 PG 拓扑。
  Immutable 基本 API、4 MiB/范围读取、必需 follower SIGKILL 时不能 ACK，
  再杀掉其余 OSD 并重启三副本后的数据/墓碑恢复均通过。
- 容量集群 `20261011-210224-14716`：主集群清理后单独创建三个 1 GiB
  临时设备，实际触发 ENOSPC；记录 236 个 durable ACK，拒绝 16 个新 ID
  且不误报 ErrDeleted。全 OSD SIGKILL/重启后，236 个 ACK 与墓碑均通过验证。
- `omnistorage-startup-20261011-210339-13791`：双 Reactor mkfs、真实 iobuf
  不足干净返回 ENOMEM、同设备重新打开，以及 OCF 内存不足干净退出、
  同设备关闭 cache 后格式化，均通过。

三套测试顺序执行、各自清理临时资源。日志：
`tests/results/read-diagnosis/byteview-integration.log`。
这不等于完整 JuiceFS 集成、robustness 网络/永久磁盘丢失矩阵或整机断电验证。
正确性门禁通过不改变上述短时性能收益尚未稳定的判断。

21:04 起的 RADOS → D → D → RADOS 四轮完整 benchmark 均通过，数据及
配置限制见 [两轮交错性能对照](juicefs-benchmark-comparison-20261011-2110.md)。
没有因为本轮 Get 延迟较低就宣布已经全面超过 RADOS。
