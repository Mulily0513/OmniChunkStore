# OmniChunkStore / RADOS：WSL 原生 x86_64 实测（2026-10-18）

测试时间为北京时间 01:51–01:56。使用当前工作区源码（包括未提交修改），HEAD 为 `ed31226e4d998c86664d994c08e5c93e30a58491`。
正式入口 `make performance` 与 `make performance-rados` 均通过。顺序为 Omni → RADOS → RADOS → Omni，每轮创建全新集群及私有数据卷。

## 结果

本窗口两轮算术均值：Omni 大文件写低 **10.4%**、小文件写低 **31.9%**；大文件读高 **7.6%**、小文件读高 **17.0%**。主要差距在小文件写。
样本较少且写入吞吐波动较大，下面是开发环境的观测值，不代表统计显著性或物理 NVMe/RDMA 部署结论。

| 指标 | Omni Immutable | Ceph RADOS | Omni 相对 RADOS |
|---|---:|---:|---:|
| 大文件写 MiB/s | 417.92 | 466.25 | -10.4% |
| 大文件读 MiB/s | 1346.30 | 1251.13 | +7.6% |
| 小文件写 files/s | 285.55 | 419.50 | -31.9% |
| 小文件读 files/s | 1973.30 | 1686.35 | +17.0% |
| Stat files/s | 13158.10 | 12882.65 | +2.1% |
| Put object ms/op | 31.06 | 25.74 | +20.6% |
| Get object ms/op | 5.16 | 4.12 | +25.5% |
| FUSE ms/op | 0.83 | 0.65 | +29.5% |
| Metadata ms/op | 0.51 | 0.46 | +9.7% |

吞吐越高越好，ms/op 越低越好。Put/Get 是 JuiceFS bench 跨阶段、混合对象大小的聚合统计，不是独立 RPC 微基准。Stat/FUSE/Metadata 同时受 JuiceFS、Redis、FUSE 和内核调度影响，不能全部归因于存储后端。
两边缓存读写次数均为 0。Delete 因异步清理导致操作次数不同（M2 3424 次，其余约 4510 次），不作为可比主指标。

## 每轮原始样本

| 顺序 | run-id | 大写 MiB/s | 大读 MiB/s | 小写 files/s | 小读 files/s | Stat files/s | Put ms/op | Get ms/op |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| M1 | 20261018-015151-236604 | 382.45 | 1286.59 | 226.50 | 2011.10 | 15567.50 | 35.28 | 5.02 |
| R1 | 20261018-015313-249100 | 536.30 | 1257.60 | 408.00 | 1707.80 | 11942.00 | 22.91 | 3.87 |
| R2 | 20261018-015412-262834 | 396.19 | 1244.67 | 431.00 | 1664.90 | 13823.30 | 28.58 | 4.36 |
| M2 | 20261018-015513-276702 | 453.39 | 1406.01 | 344.60 | 1935.50 | 10748.70 | 26.84 | 5.31 |

Omni 大写范围 382.45–453.39 MiB/s，小写 226.5–344.6 files/s；RADOS 大写范围 396.19–536.30 MiB/s，小写 408–431 files/s。每轮均有 `juicefs-bench.success`，runner 正常退出。

## 固定条件与可比范围

- WSL2 Ubuntu，Linux 6.18.54.1-microsoft-standard-WSL2，Intel i5-13600KF，20 vCPU，约 15.5 GiB RAM，4 GiB swap。WSL ext4 上的 Docker Engine 29.9.1；两边全部原生 amd64。
- 两边均为 3 MON/Monitor、3 OSD、Redis、独立 JuiceFS client；单 WSL 主机中的容器，未使用三台物理服务器。
- 8 PG、3 副本；Ceph size=3/min_size=3，关闭 PG 自动调整与压缩。Omni 为 Immutable 池；保留源码中的完整校验、持久 ACK、flush 与墓碑逻辑。
- 每 OSD 2 CPU / 3 GiB 上限；每 MON 1 CPU / 1 GiB；client 2 CPU / 2 GiB；Redis 1 CPU / 512 MiB。CPU quota 不是独占核心，Omni Reactor 仍绑核 0/1/2。
- Omni SPDK uring 文件后端、每 OSD 2048 MiB、1 Reactor/OSD、interrupt=1、OCF 关闭。Ceph 20.2.4 Tentacle BlueStore，OSD memory target 2048 MiB，cache 512 MiB，全用于元数据/RocksDB/onode，默认 buffered read/write 关闭。
- 每 OSD 24 GiB 稀疏 backing file，位于该轮独立 Docker named volume；未操作物理块设备。
- 相同 JuiceFS checkout、Go 1.25.10，按后端单独编译并固定二进制；测量阶段不编译。4 workers，每线程 512 MiB 大文件和 1000×128 KiB 小文件，bench block=1 MiB，format block=4 MiB。
- JuiceFS cache=0，无压缩、writeback/prefetch 关闭；未清宿主页面缓存，因此不是严格冷缓存测试。
- 保留原入口观测策略：Omni 1 秒服务指标采样，RADOS 不启用该 Omni 专用采样器；两边未启用额外 pprof/SDK profile。采样差异也是比较限制之一。
- 原有 cloud-wsl-enterprise、cloud-wsl-fdb、cloud-wsl-minio 保持运行，未暂停或修改。Windows/WSL 背景负载及调度仍可能造成波动。

## WSL 适配与排除样本

原仓库容器配置及已编译二进制针对 ARM64。所有适配均在独立源码快照内完成，原代码、ARM64 build 和用户未提交修改均保留。
1. Ceph 使用同一版本的官方 amd64 manifest `sha256:09ee90f6f3e0c7b9954f71d214ee05e9bbaaaea3716b1dd619603283b829f8b8`，客户端使用匹配的 x86_64 librados-devel 20.2.4；架构预检改为验证 amd64。
2. 构建镜像补 Go 1.25.10；依赖从原有 build 中对应 Git commit 的源码归档重新原生编译，不复用 ARM64 对象文件。修复快照中 liburing 兼容目录在 SPDK configure 之前的安装顺序。
3. 设置依赖卷和动态库路径；OSD 设置 seccomp:unconfined，使 Linux Docker 允许 io_uring。
4. WSL 宿主补装 jq 和 gdb。先前缺 jq、依赖挂载/库路径错误、io_uring 被 seccomp 拒绝的尝试均没有进入有效 bench，全部排除。
5. 曾尝试将 Omni SPDK 预算减到 1024 MiB：mkfs 成功，但启动时在 `kvstore_loader::replay_one_batch_done` 空指针读取崩溃，退出 139。恢复 2048 MiB 后两轮成功。该低内存故障未修改产品实现，保留诊断；具体分配失败原因未继续分析。低内存配置下已通过的一轮 RADOS 也不并入正式结果。

源码核对：`src/`、`sdk/`、`api/`、`cmd/` 除构建生成的两个 `.pb.go` 注释格式外，与当前原工作区一致。适配没有改写产品数据路径。

## 复现及证据

测试快照根目录：

`/home/huluhuifeng/mindspace/workspace/work/code/OpenStorage/OmniChunkStore/.cache/wsl-performance-20261018/workspace/OmniChunkStore`

已保留编译产物、镜像和共享依赖缓存，可直接重新跑四轮：

```bash
cd /home/huluhuifeng/mindspace/workspace/work/code/OpenStorage/OmniChunkStore/.cache/wsl-performance-20261018/workspace/OmniChunkStore
tests/wsl-performance-run.sh
```

它加载 `tests/wsl-performance-env.sh` 并依次调用正式 Make targets。默认顺序 M1 R1 R2 M2；也可传入指定标签。每轮结束由原 runner 清理该轮容器与私有数据卷。

该快照首次构建使用原 `make build`，且另用 Ceph client 镜像生成 `build/bin/juicefs-wsl-{omni,rados}`。固定二进制仅用于本次相同源码重复测量，源码变化后必须重编译。

证据根目录：`/home/huluhuifeng/mindspace/workspace/work/code/OpenStorage/OmniChunkStore/.cache/wsl-performance-20261018`。

- `comparison.json`：解析后的全部样本、均值和差值。
- `workspace/OmniChunkStore/tests/results/wsl-comparison/runs.tsv`：四个有效 run-id。
- 各 run-id 目录下的 `test-suite.log`、`juicefs-bench.success`、集群日志、指标与诊断；RADOS 额外保存 `rados-baseline/` 原生架构、资源、Ceph 配置的实际预检。
- `adaptations.patch`、`omni-compose-resolved.yml`、`rados-compose-resolved.yml`、`original-head.txt`、`original-working-tree.patch`、`product-source-diff.txt`。
- 编译日志原件位于 `/tmp/omni-wsl-compile2.log` 和 `/tmp/omni-wsl-client-compile.log`；本报告生成时另复制到证据根目录。
- 低内存失败的栈信息保存于 `osd-low-memory-core.txt`；对应 core 位于快照 workspace 根目录，仅用于诊断。

二进制 SHA256：

```json
{
  "monitor": "70de67bdd491033092c050fe8851d50e3c9e849a2f0d1a77626bf0e4b39ebdab",
  "juicefs-wsl-rados": "5958446468f072392167002e91954d5b586315702df93a7fb55c7517beb1c99b",
  "chunkserver": "bdb0d329511d84ccd3a416ac774c897222aad82cb6cf25a30e303b899adc8ee8",
  "admin": "effbd6905dcc57ec3b026b7adc01b829c54f1ea08b1bd8bf99579f9df9b6a5ce",
  "juicefs-wsl-omni": "6e77d5d66065d69855d3eff4822f93b87413b9b7edd9ac58e99ce49d271e46a5"
}
```

结论：本开发环境中，当前更值得优先优化小文件写及 Put 路径；读取吞吐本轮已有优势。需要独立压力测试/剖析才能将差距归因到校验、持久化、复制或调度中的具体环节。
