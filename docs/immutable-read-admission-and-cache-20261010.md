# Immutable 小读等待与原生写穿缓存实验

## 已排除的调度猜测

8 PG、3 副本、每 OSD 1 Reactor、每 OSD 4 SDK 连接、4 bench threads，
每线程 512 MiB 大文件和 1000 个 128 KiB 小文件。固定 JuiceFS 二进制
`55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`。
所有诊断开启 SDK metrics，不得与普通 RADOS 排名混用。

新增 `pg_lookup` 和真正的 `rpc_queue_wait` 指标。旧 `rpc_dispatch` 包含
handler 同步提交工作，不是纯排队时间，不能据此推断跨线程队列是瓶颈。

| 诊断轮次 | 小读 files/s | 三 OSD 后端等待均值 µs | 入队等待均值 µs |
| --- | ---: | --- | --- |
| 190028-71330，原绑定 | 1905.0 | 333 / 307 / 368 | 44 / 22 / 32 |
| 190257-72538，放宽已存在 io-wq worker 绑定 | 1905.3 | 345 / 348 / 353 | 23 / 14 / 11 |

PG 查找约 0.6–1 µs。运行时确认三个已存在的 io-wq worker 原来分别允许
CPU 0 / 1 / 2；在第二轮 bench 前用原生 taskset 放宽至 0–10，并核验了
`Cpus_allowed_list`。没有持续核验后续新 worker 的亲和性。小读没有改善，
因此不保留产品级绑核补丁，也不将单轮差值解释为统计显著结论。

## 复用 SPDK OCF，而不是自制对象 LRU

SPDK v24.05.x 锁定的 Open CAS 子模块为
`d1d6d7cb5f55b616d2aa5123f84ce4ece10fdb0b`，从官方 Open-CAS/ocf 获取。
复用 native `bdev_malloc_create` + `bdev_ocf_create`，仅允许代码生成 `wt`
模式，缓存大小有界，配置 0 时关闭。构建开关 `OMNISTORE_ENABLE_OCF` 默认 OFF，
配置 `bdev_cache_mb` 默认 0；未编译模块却启用配置必须拒绝启动。
这是实验性可选路径，不是已经通过全部故障恢复门禁的默认优化。

依据：[SPDK Block Device Guide](https://spdk.io/doc/bdev.html)。本地进一步检查
锁定版本的 `module/bdev/ocf/vbdev_ocf.c`、`volume.c` 与 OCF `engine_wt.c`、
`engine_ops.c`：写穿请求包含 core 写入；Flush 向 core 和 cache 提交并等待
回调。原有 SPDK uring fdatasync 补丁、PREPARED/PUBLISHED 顺序、必需副本 ACK、
SHA-256 校验、墓碑和不可复用 ID 均未更改。源码检查不能代替崩溃恢复验证。

RAM bdev 和其缓存元数据随进程崩溃丢失，重启重新创建缓存，不加载旧 RAM
状态。运行时 `metadata_volatile=false` 是 OCF 的配置字段，不能据此宣称
RAM 缓存跨进程持久；持久化仍必须依赖 core 设备和原来的 Flush 协议。

## 真实发现的启动 Bug

首轮 `20261010-201651-80217`，512 MiB cache、原 2048 MiB SPDK 内存预算：
mkfs 中 buffer pool 创建失败，但 `buffer_pool_init()` 只记录日志并返回 void，
调用方继续创建 Blob 池。core 符号化确认：
`make_open_done -> buffer_pool_get -> spdk_mempool_get(mp=nullptr)`，退出 139。
这发生在格式化过程中，不是已完成格式化后的正常退出阶段，也不是 OCF
数据复制或缓存命中代码本身崩溃。

修复：初始化返回 bool，失败时停止已创建的 shard threads，再以 ENOMEM
结束启动，禁止进入 mkfs/load。没有降低已有 buffer pool 大小来隐藏资源错误。
新增 `test_buffer_pool` 覆盖分配失败、重试成功、取还和重复清理。
真实 SPDK 负例在 `tests/integration/omnistore/localstore/startup.sh` 通过
`OMNISTORE_STARTUP_OCF=1` 启用；低内存缓存启动必须退出 244（-ENOMEM），
同一临时设备关闭缓存后可以正常格式化。core 符号化证据保存在
`tests/results/ocf-cache/core-backtrace-symbolized.txt`；分析后删除约 2.05 GiB core。

第一次修复的原生负例 `omnistorage-startup-20261010-202626-82946` 已通过，
但还记录 shard thread 未退出警告；随后补齐 shard stop，须以新一轮日志
验证，不能将旧轮结果当作完整清理已验证。

第二轮 `omnistorage-startup-20261011-155022-56338` 使用
`87fa23d0dd4137abf4b9c633a8bbe1e4aa9dab4ee1a5c6b10a00c7d66bab0075`：
基础双 Reactor/iobuf 负例和新的 OCF 低内存负例全部通过，实际退出 244，
关闭缓存后同设备 mkfs 通过；低内存日志不再出现 thread 未退出警告。
该候选同时将 cache line 改为 64 KiB，测试针对本版本重新执行。

## 4 KiB cache line 的诊断结果

候选 `8ae68e09f805deb8d50c0c352c6153130db87c96391ce61598049864af0e1291`，
`20261010-202423-81651` 全部 bench 完成并清理。cache 每 OSD 512 MiB，
SPDK 预算显式增至 2560 MiB，Docker MemUsage 约 1.36 GiB/OSD（不是单独采集的
进程 RSS）；这与先前 2048 MiB
诊断不是严格等内存比较。没有清宿主页缓存，只有一套临时存储集群运行。

| 项目 | 观测值 |
| --- | ---: |
| 大文件写 MiB/s | 293.26 |
| 大文件读 MiB/s | 1478.90 |
| 小文件写 files/s | 353.7 |
| 小文件读 files/s | 2345.7 |
| Stat files/s | 12727.2 |
| 小读后端等待，三 OSD 均值 µs | 137 / 143 / 147 |
| 小读 SHA-256，三 OSD 均值 µs | 55 / 53 / 52 |

原生 OCF before/after JSON 在该结果目录的 `spdk-iostat/`。
不能直接将 `rd_hits.percentage` 当作读命中率：该字段的分母包含写请求；
读命中率应由 before/after 的 hits 和 rd_total 差值计算，且采集区间包含
format/mount/cleanup，不仅是 small-read 子阶段。此次吞吐仍有退步项目，
不接受为最终性能胜利。下一步测试较大 cache line 的额外开销，并用相同
SPDK 内存预算做开/关对照，再验证冷启动恢复；不以扩大缓存代替真实优化。

## 同预算 64 KiB cache line 开/关对照（2026-10-11）

同一 `87fa...0075` 二进制、同一 2560 MiB SPDK 预算及其他参数；
`20261011-155115-56569` 关闭 cache，清理后再运行
`20261011-155255-57839` 启用 512 MiB cache。两轮诊断 bench 均退出 0，
私有卷全部清理，不使用旧 cluster 或旧 RAM cache。

| 项目 | Cache 关闭 | Cache 开启 |
| --- | ---: | ---: |
| 大文件写 MiB/s | 277.80 | 325.03 |
| 大文件读 MiB/s | 1488.22 | 1443.44 |
| 小文件写 files/s | 344.4 | 362.0 |
| 小文件读 files/s | 1613.6 | 2043.3 |
| Stat files/s | 18969.2 | 17615.3 |
| Put ms/op | 38.61 | 33.51 |
| Get ms/op | 4.54 | 3.13 |
| 小读后端等待，三 OSD 均值 µs | 408 / 416 / 492 | 91 / 116 / 122 |

原生 OCF read hits / total 差值为 1123/1242、1558/1788、1498/1727；
总计 4179/4757，约 87.85%。该区间包含 mount/format/cleanup 及大小读，
不是单独的 small-read hit rate。三个 OSD native OCF errors=0、dirty=0。
后者只是写穿缓存的观测结果，不能代替进程崩溃后的持久性证明。

小读约提高 26.6%，但大读和 Stat 不占优；只有单组顺序比较，未宣称统计显著，
未与旧 RADOS 数字拼接排名。当前缓存保持显式 opt-in、构建默认 OFF，
接下来针对该候选执行必需副本离线、全 OSD SIGKILL 和真实 ENOSPC 恢复门禁。

## 当前缓存候选的真实恢复门禁

`make integration-omnistore` 在 `87fa...0075` 上退出 0，主集群和容量集群
显式使用 512 MiB OCF、2560 MiB SPDK 预算和 64 KiB cache line：

- `20261011-155535-59219`：8 PG Mutable SDK CRUD、2 PG Immutable 合约，
  必需 follower SIGKILL 后拒绝成功 Put ACK；其余 OSD 也 SIGKILL 后全部重启，
  数据/范围读/4 MiB caller-owned ReadChunkInto/墓碑恢复通过。
- `20261011-155733-59827`：专用 1 GiB 实际 ENOSPC，保存 236 个 durable
  ACK，16 个新 ID 安全拒绝；全 OSD 崩溃重启后，236 个 ACK 和墓碑全部验证。
  原生 RPC 也确认该容量集群实际 bdev 为 `uring0-cached`、mode `wt`、
  cache_line_size `64`，证据在 `tests/results/ocf-cache/capacity-active-bdevs.json`。
- `omnistorage-startup-20261011-155841-59214`：基础双 Reactor/iobuf 失败及
  重开、OCF 低内存失败和关闭 cache 后同设备 mkfs 均通过。

这证明上述进程崩溃/容量场景，没有覆盖整套 network/storage fault matrix，
也不等同于真实整机断电验证。原有 all-required-replica ACK、SHA、Flush 和
墓碑协议未修改；缓存默认仍关闭。所有本轮项目私有卷和 build helper 已清理，
保留六个用户容器以及共享依赖缓存，宿主可用约 94 GiB。

进一步把“不得出现 shard thread 未退出警告”写成负例断言后，
`omnistorage-startup-20261011-160427-62263` 再次全部通过，退出 0 并清理。
随后普通 RADOS / Omni 配对见
[16:01 普通 benchmark](juicefs-benchmark-comparison-20261011-1601.md)：
大写 380.14 / 319.80 MiB/s，小读 2439.4 / 2697.0 files/s；大读仍明显落后，
未达到全面超过目标。该表关闭 SDK metrics，不与前面的诊断结果混排。
