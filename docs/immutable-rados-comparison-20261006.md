# JuiceFS Immutable Chunk / RADOS 性能对比（2026-10-06）

## 本轮基线

冻结代码，交替运行三轮 `make performance` / `make performance-rados`。
每轮使用全新临时集群，清理完成才开始下一轮。复用已有镜像和依赖缓存，
先增量编译 ChunkServer；不改 JuiceFS 核心或 benchmark 代码。

共同配置：3 MON、3 OSD、Redis 元数据、1 JuiceFS 客户端，共 8 个运行容器；
8 PG、3 副本、4 threads；每线程 256 MiB 大文件、1000 个 128 KiB 小文件；
bench block 1 MiB、JuiceFS format block 4 MiB、compression none、cache-size 0。
Omni 使用 Immutable Pool（SDK PutChunk/ReadChunk，不走 Mutable/Multi-Raft），
每 OSD 24 GiB 稀疏设备，避免小对象 4 MiB 预分配导致 ENOSPC。

限制：同一台 Docker Desktop 宿主机，而非三台独立物理机；不清空系统页缓存，
不能称为冷读。Omni 为 ARM64/SPDK io_uring，当前缓存的 Ceph 服务端镜像为
AMD64/Ceph Pacific 16.2.15/FileStore（容器内 `ceph --version` 核实），在 ARM64 主机上运行。
JuiceFS 两侧客户端为 ARM64。
容器拓扑和负载对齐不等于存储引擎、CPU 架构、调度资源、故障可用性语义全部对齐；
此结论只适用于当前测试环境，不代表现代 Ceph BlueStore 的最终产品对标。

## 三轮逐指标中位数

| 项目 | Immutable | RADOS | 比较 |
| --- | ---: | ---: | --- |
| 大文件写 MiB/s | 232.58 | 252.85 | RADOS 吞吐 1.09 倍 |
| 大文件读 MiB/s | 1713.89 | 2419.84 | RADOS 吞吐 1.41 倍 |
| 小文件写 files/s | 315.0 | 605.3 | RADOS 吞吐 1.92 倍 |
| 小文件读 files/s | 2494.5 | 2606.1 | RADOS 吞吐 1.04 倍 |
| Stat files/s | 17407.5 | 29350.9 | RADOS 吞吐 1.69 倍 |
| FUSE ms/op | 0.91 | 0.56 | Immutable 耗时 1.63 倍 |
| Update meta ms/op | 0.54 | 0.42 | Immutable 耗时 1.29 倍 |
| Put object ms/op | 29.74 | 22.47 | Immutable 耗时 1.32 倍 |
| Get object ms/op | 3.25 | 2.03 | Immutable 耗时 1.60 倍 |
| Delete object ms/op | 6.06 | 2.02 | 操作数不等，仅作诊断参考 |

所有六轮均有 `juicefs-bench.success`，Put 每轮 4256 operations，Get 每轮 4260。
Cache 读写都是 0 operations，**没有测试**，不能以 0 ms 当作性能达标。
Delete 是 bench 期间异步清理的统计：Omni 为 4254/4250/4255，RADOS 为
4232/4256/4256，不是严格等工作量的独立删除 benchmark。
Stat、FUSE、Update meta 涉及 JuiceFS 和 Redis，不能直接全部归因于 ChunkServer。

原始数据位于 `tests/results/<run-id>/test-suite.log`：

| 轮次 | Immutable run-id | RADOS run-id |
| --- | --- | --- |
| 1 | 20261006-023823-56607 | 20261006-023953-57719 |
| 2 | 20261006-024042-58111 | 20261006-024211-59203 |
| 3 | 20261006-024300-59644 | 20261006-024423-60611 |

| 吞吐项目 | Immutable 三轮 | RADOS 三轮 |
| --- | --- | --- |
| 大文件写 | 185.75 / 232.58 / 419.03 | 252.85 / 252.82 / 291.70 |
| 大文件读 | 1713.89 / 1823.55 / 1619.56 | 2398.47 / 2419.84 / 2667.01 |
| 小文件写 | 315.0 / 302.2 / 485.7 | 531.2 / 605.3 / 758.8 |
| 小文件读 | 2518.7 / 2494.5 / 2218.6 | 2606.1 / 2567.4 / 3207.3 |

大文件写波动明显，不能挑第三轮 419.03 MiB/s 宣称稳定领先。

## 定位下一步

现有 `performance-summary.txt` 显示 PREPARE 和持久化等待远大于序列化耗时。
新增有界阶段指标：每个副本的 `immutable_prepare` 下 `checksum`、`buffer_copy`、
`data_write`、`data_flush`、`record_sync`、`record_flush`；Publish/Remove 的
`record_sync`。其中 data_write 包括初始对象名元数据同步，原 backend_io 并不包括。
各阶段包含/并行关系必须保留，不能把副本总和加成单请求延迟。

数据写入 → 数据持久化 → PREPARED 元数据同步/持久化 → 三副本 PREPARE 确认
→ 三副本 PUBLISHED 同步/持久化 → 成功，这个顺序保持不变。
本轮性能成功不等于故障矩阵或完整集成测试成功。

### 细分指标实测

`20261006-083327-85770`（只增加阶段计时，未改变 flush 调度）成功执行相同长负载：

| 每副本阶段均值 | OSD1 | OSD2 | OSD3 |
| --- | ---: | ---: | ---: |
| checksum ms | 0.262 | 0.235 | 0.230 |
| buffer_copy ms | 0.039 | 0.028 | 0.035 |
| data_write ms | 3.287 | 3.430 | 3.439 |
| data_flush ms | 4.083 | 4.365 | 4.160 |
| PREPARED record_sync ms | 0.286 | 0.369 | 0.309 |
| PREPARED record_flush ms | 2.495 | 2.843 | 2.412 |

这证明屏障等待比 SHA/拷贝/状态元数据同步均值大，但它们是不同副本的阶段均值，
不是通过相加即可得到单请求延迟。data_write 同时包含对象初始化和实际数据 I/O。

### 同一 poll 周期合并 flush 的候选改动

`flush_batcher` 增加可注入调度，生产使用现成 `spdk_thread_send_msg()` 延后一次提交；
请求只在自己的写入完成后入队。队列在物理 flush **提交时**封闭，晚到请求仍等待
下一次物理屏障，完成前不 ACK；调度失败退回原来的立即提交，不把写入失败改为成功。
消息持有 BlobStore manager 引用，避免调度任务先于 owner 生命周期结束。

普通单测和 Linux ASan/UBSan 测试通过：提交前不 ACK、同轮合并、晚到写不加入在途
屏障、失败传播、回调重入的后续阶段、同步提交失败。`test_immutable`（摘要契约）和
`test_pg_boundary` 通过；它们不能替代 PG 完整正确性/故障测试。

当前版本真实 Immutable 故障测试（8 PG、3 副本、90 秒流量）：

| 场景 | run-id | 操作历史 | 结果 |
| --- | --- | ---: | --- |
| OSD1 SIGKILL，原数据卷重启 | 20261006-083851-88744 | 3142 | 通过；Put 1314、Read 657、Delete 166、冲突拒绝 657、删除后重建拒绝 166；unknown 16，mismatch 0 |
| OSD1 网络隔离 10 秒，原 IP 恢复 | 20261006-084126-89555 | 2925 | 通过；Put 1226、Read 613、Delete 153、冲突拒绝 613、删除后重建拒绝 153；unknown 14，mismatch 0 |

没有自动换主、quorum 降级、跳过 checksum、取消屏障或提前成功。
仍未验证 VM 断电、磁盘损坏、完整故障矩阵和最终全量集成测试。

首轮候选样本 `20261006-083624-87122` / `20261006-083757-88286`：大文件写
304.66 / 330.95 MiB/s，小文件写 339.5 / 473.8 files/s；RADOS 仍更快。
候选样本每 OSD 物理 flush 为 13694/13802/13759，计时基线为 13076/13087/13154，
逻辑 flush 均为 21300。物理次数没有下降，不能仅凭单轮更快宣称合并优化有稳定收益。
以下已补齐三轮，保留与否仍需由受控 A/B 和恢复测试决定，不能用不同时间的绝对吞吐
变化单独证明候选的因果收益。

### 当前候选版本三轮重复对比

| 轮次 | Immutable run-id | RADOS run-id |
| --- | --- | --- |
| 1 | 20261006-083624-87122 | 20261006-083757-88286 |
| 2 | 20261006-084433-90447 | 20261006-084605-91603 |
| 3 | 20261006-084657-92099 | 20261006-084832-93288 |

六轮均成功，代码及参数不变。与上面的旧基线独立统计，不混合取中位数。

| 项目 | Immutable 中位数 | RADOS 中位数 | 当前比较 |
| --- | ---: | ---: | --- |
| 大文件写 MiB/s | 304.66 | 330.95 | RADOS 吞吐 1.09 倍 |
| 大文件读 MiB/s | 1345.94 | 2076.23 | RADOS 吞吐 1.54 倍 |
| 小文件写 files/s | 335.7 | 564.6 | RADOS 吞吐 1.68 倍 |
| 小文件读 files/s | 1773.7 | 2373.8 | RADOS 吞吐 1.34 倍 |
| Stat files/s | 15952.8 | 27720.9 | RADOS 吞吐 1.74 倍 |
| FUSE ms/op | 0.81 | 0.50 | Immutable 耗时 1.62 倍 |
| Update meta ms/op | 0.73 | 0.50 | Immutable 耗时 1.46 倍 |
| Put object ms/op | 22.55 | 18.07 | Immutable 耗时 1.25 倍 |
| Get object ms/op | 3.89 | 2.33 | Immutable 耗时 1.67 倍 |
| Delete object ms/op | 5.42 | 3.15 | 操作数不同，仅作诊断参考 |

| 吞吐项目 | Immutable 三轮 | RADOS 三轮 |
| --- | --- | --- |
| 大文件写 | 304.66 / 312.99 / 280.97 | 330.95 / 324.58 / 334.66 |
| 大文件读 | 1240.02 / 1345.94 / 1453.95 | 2200.31 / 2076.23 / 2059.61 |
| 小文件写 | 339.5 / 335.7 / 307.8 | 473.8 / 638.0 / 564.6 |
| 小文件读 | 1773.7 / 1342.7 / 1882.5 | 2373.8 / 2891.7 / 2316.5 |

Put 每轮 4256、Get 每轮 4260；Delete 为 Omni 4249/4256/4256、RADOS
4139/4056/4076。Cache 两侧仍为 0 operations，不是已覆盖的测试。
目前没有任何一项中位数超过 RADOS，目标仍未达成。
优化候选通过上述两个恢复场景，但不是已经证明的稳定性能提升。

本轮没有构建/拉取新镜像。每套临时集群均在下一套启动前删除自己的容器、数据卷
和网络，共享依赖缓存及用户原有服务保留。最终按 Compose project 标签逐一核对
本轮 15 个项目：没有遗留容器、数据卷、网络；宿主机剩余约 108 GiB。
BuildKit 仍为 3.338 GB，镜像仍为 33 个 / 17.48 GB，均未因本轮创建新副本。

当前候选构建 SHA-256（没有替代 Git 提交，只用于结果对应）：

```text
build/bin/chunkserver
a241598fa822febc9909b3cabc755e6f3aab878085046feb5171ba8ce3a74d1c
src/chunkserver/localstore/flush_batcher.h
f5481a4509acbb5062725c2b3de3be0b0ad8f8e018309b4d641239d8546b99fa
src/chunkserver/pg/immutable/pg.cc
eab9274a20fd418055c497fcf9dd0d0a9f4677eb57a30864518cf90f4fe4c71c
```

补充验证限制：macOS Apple clang ASan 运行时在进入 main 前初始化自锁，`sample`
定位到 libclang_rt / dyld 的 ShadowMemory 初始化，已终止自己启动的该进程；
不是一个已执行并通过的 macOS ASan 测试。随后在 Linux Docker 构建镜像内使用
GCC ASan+UBSan 编译并执行同一单测，通过。这个额外校验发生在性能轮次之外。

### 后续有证据支持的方向

本地 Ceph `src/blk/kernel/KernelDevice.cc` 的 `flush()` 使用 `fdatasync()`。
当前 SPDK io_uring Flush 补丁使用 `io_uring_prep_fsync(..., 0)`。
可评估现成的 `IORING_FSYNC_DATASYNC`：
[liburing 说明](https://man7.org/linux/man-pages/man3/io_uring_prep_fsync.3.html) 和
[Linux fsync/fdatasync 说明](https://man7.org/linux/man-pages/man2/fsync.2.html) 指出它仍需
持久化数据及正确读取所必需的文件元数据，不必同步与读取无关的时间戳。
Omni 的对象状态/xattr 是设备文件里的 SPDK 元数据页，不是设备文件自身的 inode xattr。
这是待测候选，不是已经实施/证明的收益；任何改动仍需验证稀疏文件扩展、恢复和错误传播。
