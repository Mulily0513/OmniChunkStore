# Immutable regular-file I/O 诊断（2026-10-08）

## 结论

**不采用缓冲 io_uring 候选。** 在相同候选二进制下，缓冲模式产生明显
写入回退；撤回新增的 SPDK 选项补丁、CMake helper、OSD 配置和 Compose
环境变量。缓存 SPDK 源文件同步恢复，仅保留既有 Flush 补丁。
重新编译后的 ChunkServer SHA-256 恢复为
`f51d1964d83c418002679634fbc14bf324b296155b8267923770fc772f91709e`，
immutable、flush_batcher、object_xattr 三个单元可执行程序均实际通过。
不以未注册测试的 `ctest` 空结果当成验证成功。

## 同一二进制对照

实验二进制 SHA-256 为
`c1580539d6a86414ee46b9065222de5d117b6cb3dbe364402a608d943169ff63`。
缓冲模式 run-id `20261008-014553-2415`；Direct 模式
`20261008-014858-3579`。两轮 `compose.log` 均确认三个 OSD 实际打开模式，
且 benchmark、成功标记、整套运行状态均成功。两轮都启用 SDK 诊断指标，
因此不计入无诊断的 RADOS/Immutable 对比基线。这是单组诊断，不是
多轮统计显著性结论，也不将它与更早的 RADOS 样本拼成排名。

配置：8 PG、3 副本；每 OSD 一个 Reactor、24 GiB 稀疏设备；SDK 每 OSD
4 连接；4 threads，每线程 256 MiB 大文件与 1000 个 128 KiB 小文件；
bench block 1 MiB、format block 4 MiB、cache-size 0、无压缩、不清宿主页缓存。

| 项目 | Direct | Buffered |
| --- | ---: | ---: |
| 大文件写 MiB/s | 411.16 | 152.19 |
| 大文件读 MiB/s | 1931.00 | 1848.55 |
| 小文件写 files/s | 548.4 | 425.4 |
| 小文件读 files/s | 2381.4 | 2817.5 |
| Stat files/s | 17727.8 | 19312.8 |
| FUSE ms/op | 0.50 | 0.75 |
| Update meta ms/op | 0.46 | 0.48 |
| Put object ms/op | 15.12 | 36.60 |
| Get object ms/op | 2.58 | 2.00 |
| Delete object ms/op | 1.03 | 1.34 |
| Cache 写/读 | 0 operations | 0 operations |

Put 均为 4256 次、Get 均为 4260 次、Delete 均为 4256 次。Cache 未测试。
缓冲模式部分读取改善，不足以覆盖写回退，也不能认定大文件读有改善。

## 阶段证据与解释边界

`performance-summary.txt` 来自真实 OSD 指标。Direct 各 OSD
`immutable_prepare:data_write` 均值约 1.59–1.82 ms，Buffered 约
4.78–9.10 ms；`record_flush` 分别约 0.76–0.88 / 1.84–1.97 ms。
Direct `read:backend_io` 约 0.52–0.87 ms，Buffered 约 0.26–0.56 ms。
这些混合负载区间包含等待，不可相加当成端到端延迟。

两侧逻辑 durability barrier 都是每 OSD 21300 次；实际 device_flush
Direct 为 17020/17157/17073 次，Buffered 为 16416/16121/16115 次。
因此没有“缓冲模式多做了物理 Flush”的测量证据；不能凭猜测将回退
归因于额外隐式 Flush。后续应调查写 I/O 与屏障调度，而非弱化持久化。

## 正确性与资源边界

候选始终保留真实 fdatasync、全部副本 ACK、数据先于 PREPARED 的屏障、
PUBLISH 屏障、SHA-256 校验、墓碑与 ID 不复用语义。候选仅通过 benchmark
和针对性单元，**没有完成其自身故障恢复矩阵，且已撤回**；此前稳定版本
的恢复结果不能算到候选头上。完整对照基线见
[同日报告](juicefs-benchmark-comparison-20261008.md)。

两轮临时集群和编译项目均已清理；恢复后宿主约 105 GiB 可用，只保留
原有用户容器。没有拉取或重建 Docker 镜像，没有删除用户卷或共享依赖缓存。
