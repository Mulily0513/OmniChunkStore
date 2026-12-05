# 大响应原生 Protobuf aliasing 实验（2026-10-10）

## 证据与优化边界

上一组真实 JuiceFS bench 的大对象阶段指标：backend_io 9.189 ms、SHA-256
3.454 ms、response_copy 0.782 ms、TCP response_serialize 0.805 ms。
不同样本和父子阶段不能相加当成单请求总耗时；本实验只针对最后一项，
不声称能消除全部 2.15 倍读取差距。原始对照见
[12:28 实测](juicefs-benchmark-comparison-20261010-1228.md)。

不取消完整 checksum、数据/元数据 Flush、PREPARE/PUBLISH、全固定副本
durable ACK、墓碑或 ID 不复用；不改变 SPDK/PG/SDK 语义，也不增加读缓存。

## 实现

利用当前原生 Protobuf 的 `CodedOutputStream::EnableAliasing(true)` 和
`ZeroCopyOutputStream::WriteAliasedRaw()`。新 sink 只保存编码器的小块输出和
借用的 bytes 字段，字段、tag、长度、错误码、unknown fields 均由原编码器处理。
它不是自定义 Protobuf 编解码器，也不是新的线程池。

大于等于 256 KiB 的响应在原有 Done 所在线程执行原生序列化，现有连接 writer
用 POSIX `sendmsg` scatter/gather 发送；小响应继续走原有连续 string 路径。
发送队列独占持有整个 Protobuf response，借用字段直到发送完成或关闭队列
丢弃时才释放。处理 EINTR、向量内/跨向量部分发送、IOV_MAX、EPIPE 和零进展。
仍在业务 Done（包括所有原持久化屏障）之后入队，不提前发送成功 ACK。

此前撤回的实验把整个序列化移至 writer；本次不这样做，只消除冗余大块复制。

## 定向测试

- `test_protobuf_frame`：0/1/127/128/4095/4096/256 KiB/4 MiB，负业务状态和
  varint/fixed32/fixed64/length-delimited unknown fields；逐字节对照原生
  SerializeAsString，检查大字段确实借用了原 Message 内存。
- 真实 stream socket 发送 header/body 并验证字节，关闭对端后安全失败，无 SIGPIPE。
- 受控短写/EINTR/IOV_MAX 分批，验证无丢失/重复/乱序；EPIPE 和零进展失败。
- 实际 TCP server 异步乱序 4 MiB 响应、原错误帧、超限拒绝、慢客户端背压、
  stop 后才 Done 的所有权测试重复 10 次通过。
- 上述两个测试另以 ASAN + UBSAN、detect_leaks=1 编译运行通过。
- 新测试接入 make unit；本轮没有宣称完整 make unit 已运行。

## 冻结二进制四轮结果

基线 A：`f037be70ea0e23b166eafee6bb72f4a64b67cc42a1e1826d57bd525e9c7c51e5`，
保存为 `build/bin/chunkserver-before-alias-f037`。
候选 B：`16f37596b7d7a1fe09e478bfea82555eb4c6abeeb9b8b4223be0afe95e150222`，
保存为 `build/bin/chunkserver-alias-candidate`。

顺序 B/A/A/B；每次使用全新集群、前一轮清理完才替换二进制并启动下一轮。
8 PG / 3 副本 / 单 Reactor / SDK 共享 4 连接；4 threads、256 MiB 大文件、
1000×128 KiB 小文件、bench 1 MiB / format 4 MiB、cache-size 0、无压缩、
24 GiB/OSD。SDK metrics/pprof 关闭，C++ 指标及原生 SPDK 快照保留。
本轮没有重跑 RADOS，不把下面视为新的 RADOS 对照。

| 项目 | B1 | A1 | A2 | B2 |
| --- | ---: | ---: | ---: | ---: |
| Run ID | 20261010-123853-91380 | 20261010-124032-93098 | 20261010-124204-94320 | 20261010-124336-95513 |
| 大写 MiB/s | 177.42 | 322.79 | 340.91 | 349.03 |
| 大读 MiB/s | 1599.74 | 1605.66 | 1440.54 | 1546.32 |
| 小写 files/s | 351.1 | 388.0 | 415.5 | 411.9 |
| 小读 files/s | 2193.3 | 2222.6 | 2046.3 | 2063.2 |
| Stat files/s | 13649.7 | 20827.9 | 18248.7 | 16219.0 |
| FUSE ms/op | 0.84 | 0.66 | 0.63 | 0.63 |
| Metadata ms/op | 0.53 | 0.52 | 0.54 | 0.53 |
| Put ms/op | 33.17 | 20.55 | 19.34 | 18.76 |
| Get ms/op | 2.36 | 2.70 | 2.86 | 3.21 |
| Delete ms/op | 3.24 | 1.27 | 1.76 | 1.48 |

每轮 Put/Get/Delete 均为 4256/4260/4256 次；Cache 均 0 次，不算测得性能。
四轮均有 success marker、all suites passed，批处理退出码 0；逐项目确认
临时容器与数据卷均已清理。没有因为 B1 写入慢就删除该样本或只报告 B2。

| 大对象阶段均值 ms（sum/count 汇总三 OSD） | B1 | A1 | A2 | B2 |
| --- | ---: | ---: | ---: | ---: |
| backend_io（260 次） | 4.791673 | 6.453231 | 5.585488 | 9.696650 |
| allocation（260 次） | 0.002415 | 0.004177 | 0.003308 | 0.002542 |
| checksum（260 次） | 2.187500 | 2.163912 | 2.317546 | 2.285477 |
| response_copy（256 次） | 0.685645 | 0.589234 | 0.647051 | 0.614426 |
| TCP serialize（gt_4m，252 次） | 0.008647 | 0.358083 | 0.351992 | 0.007012 |

TCP 大响应序列化从 A 均值约 0.355 ms 降到 B 约 0.00783 ms，下降约 97.8%，
结合原生编码字节对照和字段地址验证，可以确认目标复制开销确已消除。
但 B 大读均值 1573.03 vs A 1523.10 MiB/s，仅高约 3.3%，没有稳定/统计
显著的端到端提速证据。B 小读约低 0.3%，Stat 均值低约 23.6%；不能称为
全面优化成功，也不能把无直接数据 RPC 的 Stat 全部归因为这个改动。

B1 大对象每副本 data_flush 均值 108.94 ms，A1/A2 为 45.21/42.08 ms，
data_write 为 52.46 vs 27.64/28.63 ms（各 768 次）；慢点实际落在写入/屏障
等待。本候选未改这些路径，但这不足以证明差异必然只是环境噪声。宿主当时
约 35 GiB 内存已用、16 GiB compressor；未采集本轮 C++ CPU profile，不能
伪称有火焰图归因。全部原始差异保留，以后继续验证。

当前只保留明确减少大块复制的局部改进，不将其作为“整体性能超过 RADOS”
的证据。主要读取差距还需检查 I/O 完成调度、完整 checksum 和 SDK 解码。
当前 OpenSSL 为原生 ARM64 3.0.2，CPU 已暴露 sha2/sha3/sha512，不能凭感觉
声称没有硬件 SHA 加速；SPDK 当前原生 accel API 也没有 SHA-256 提交入口，
不虚构可以直接调用的加速 API。

## 候选自身的真实故障门禁

16f375 已完整通过本轮 `make integration-omnistore`（外层退出码 0）：

- `20261010-124536-96797`：8 Mutable PG + 2 Immutable PG；正常 SDK
  验证、缺必需副本安全拒写（0.43 s）、全 OSD SIGKILL 后恢复（5.05 s）通过。
- `20261010-124730-97469`：独立容量集群触发真实 ENOSPC，保存 236 个
  durable ACK、拒绝 16 个新 ID；全部 OSD 崩溃/重启后验证所有 ACK 和墓碑
  正确（6.00 s），没有用删除错误掩盖容量拒写。
- `omnistorage-startup-20261010-124841-96792`：双 Reactor 格式化、真实
  iobuf 耗尽时干净 ENOMEM 退出、同设备重新打开的负向启动测试通过。

以上均为候选自身的结果，不沿用旧 f037 的通过记录。已确认本轮临时项目的
容器和数据卷均清理完，6 个用户容器保持运行，宿主约 99 GiB 可用。
最终完整 JuiceFS integration 以及全面超过 RADOS 的目标仍未完成。
