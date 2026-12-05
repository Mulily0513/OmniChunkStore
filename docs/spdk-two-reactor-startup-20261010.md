# 双 Reactor 启动失败修复与性能筛查

## 问题与根因

性能筛查 `20261009-142614-4977` 使用 8 PG、三副本、每 OSD 两个 Reactor。
OSD3 在 SPDK BlobStore load 时报告 iobuf 大缓冲池耗尽，随后退出 139。
该轮未进入有效 benchmark，不能算性能成绩。

原 Docker/test 配置只有 small=1024 / large=64。SPDK bdev 和 accel 各有
每线程 iobuf cache；增加 Reactor 及公共 SPDK 线程后，64 项不足。
当前依赖的大 buffer 大小实际为 1025 KiB，因此也不能直接恢复原生 1024
项默认值而忽略每 OSD 约 1 GiB 的大池内存开销。

另一个独立错误在应用的失败清理：即使 BlobStore load 失败，仍无条件调用
`spdk_bs_free_io_channel(nullptr)`，并试图 unload 未加载的 BlobStore。
成功加载后分配应用 IO channel 的返回值也没有检查。

## 修改

- BlobStore/channel 明确初始化为空；只释放存在的 channel，只卸载存在的
  BlobStore。成功加载但应用 channel 分配失败时，报告 ENOMEM，保留有效
  BlobStore 供正常 shutdown 卸载。
- SPDK 已销毁的 device 不再保留在 manager 中；卸载成功后也清空指针。
- Docker/test 和 no-huge 缺省池调整为 small=2048 / large=256，用于当前
  一／双 Reactor 的小型部署。不是任意核数的自动容量保证；显式配置仍优先。
- 新增真实 SPDK 测试 `tests/integration/omnistore/localstore/startup.sh`，
  接入 `integration-omnistore`。独立容器、临时稀疏设备，不启动第二套集群，
  禁止 core dump，测试完成清理自有临时资源。

不改变 Immutable 的固定副本 durable ACK、data Flush、PREPARED/PUBLISHED
屏障、完整 SHA-256、墓碑或 ID 不复用语义；不改为多数派成功。

## 已取得的验证

固定二进制基线 `8d2890893ec04269c59e6e31d114569f796c7cfb61375b99b91b3d0c348d8826`
在测试 `omnistorage-startup-20261010-115144-76256` 中，以正常池完成双 shard
mkfs，再把 large pool 改为 SPDK 接受的最小值 8。实际 load 耗尽缓冲后
重现 SIGSEGV，退出 139。保留日志，无 core 文件。

修复二进制 `297cec33a830a31d262127945c0419fff283127370440761c709a6bfcd9f7615`
在 `omnistorage-startup-20261010-115225-76426` 中，同一负向场景返回干净的
ENOMEM（Linux shell exit 244），不再 SIGSEGV。该轮尚未包含后来补入的
同盘重新加载断言；需要单独复测最新脚本。

一次在增量链接期间误启动的测试 `omnistorage-startup-20261010-115211-76375`
因可执行文件正在替换而退出 126，没有执行 mkfs，不计为存储验证。

最新完整负向脚本在 `omnistorage-startup-20261010-115606-78111` 通过：真实
ENOMEM 干净退出后，以正常池重新打开同一设备，两个 shard 均 load 成功，
随后 SIGINT 正常卸载并返回 0。前两次新增 reopen 断言的试跑没有启用
blob_log 组件，load 成功 INFO 日志不可见，因此断言失败；退出均为 0。
修正测试日志配置后没有降低两 shard 成功断言。

双 Reactor 性能筛查 `20261010-115248-76524` 已完成 bench，success marker、
all suites passed 存在；项目容器及数据卷已清理。大写 338.76 MiB/s，
大读 1024.43 MiB/s，小写 431.1 files/s，小读 1443.7 files/s，Stat
17479.8 files/s，FUSE/meta 0.63/0.51 ms，Put/Get/Delete 19.18/2.87/1.65 ms。
单轮不能证明双 Reactor 优化有效，继续做 B/A/A/B 交错筛查（B=2 Reactor，
A=1 Reactor），四轮保持同一新二进制和相同 iobuf 配置。

## B/A/A/B 完整结果

四轮 8 PG / 3 副本 / SDK 共享 4 连接，4 threads、256 MiB 大文件、
1000×128 KiB 小文件、1 MiB bench block / 4 MiB format block、cache-size 0、
compression none、24 GiB/OSD；SDK metrics/pprof 关闭，原生 SPDK 快照开启。
二进制均为上述 297cec；仅 Reactor 数和相应非重叠 CPU 范围不同。
本轮未重新运行 RADOS，因此下面只是 OmniStore 配置筛查，不是新 RADOS 对照。

| 项目 | B1（2 核） | A1（1 核） | A2（1 核） | B2（2 核） |
| --- | ---: | ---: | ---: | ---: |
| Run ID | 20261010-115248-76524 | 20261010-115629-78189 | 20261010-115755-79356 | 20261010-115925-80585 |
| 大写 MiB/s | 338.76 | 459.86 | 462.07 | 327.46 |
| 大读 MiB/s | 1024.43 | 1697.18 | 1460.49 | 953.85 |
| 小写 files/s | 431.1 | 525.3 | 514.3 | 272.5 |
| 小读 files/s | 1443.7 | 1943.6 | 1980.0 | 834.4 |
| Stat files/s | 17479.8 | 18988.3 | 20928.5 | 10873.2 |
| FUSE ms/op | 0.63 | 0.50 | 0.51 | 0.96 |
| Metadata ms/op | 0.51 | 0.47 | 0.52 | 0.74 |
| Put ms/op | 19.18 | 14.22 | 14.24 | 23.30 |
| Get ms/op | 2.87 | 2.85 | 2.80 | 4.38 |
| Delete ms/op | 1.65 | 1.00 | 5.03 | 2.93 |

Put/Get/Delete 均为 4256/4260/4256 次。Cache 均 0 次，不算测得性能。
四轮 success marker 和 all suites passed 均存在，逐项目确认临时容器及数据卷
已清理。B 大读均值 989.14，A 1578.835 MiB/s（B 低约 37.4%）；B 小读均值
1139.05，A 1961.8 files/s（B 低约 41.9%）。Delete 有单轮 5.03 ms 异常波动，
不选择性隐藏，也不据该项宣称双核更优。

| 大对象阶段均值 ms | B1 | A1 | A2 | B2 |
| --- | ---: | ---: | ---: | ---: |
| backend_io（260 次） | 7.707735 | 7.640050 | 6.122912 | 6.803738 |
| allocation（260 次） | 0.003781 | 0.001942 | 0.008515 | 0.004462 |
| checksum（260 次） | 2.676812 | 2.239165 | 2.351454 | 3.033569 |
| response_copy（256 次） | 0.631859 | 0.509273 | 0.531191 | 0.957426 |
| TCP serialize（gt_4m，252 次） | 0.587782 | 0.619964 | 0.405306 | 0.578607 |

数值由三 OSD sum/count 汇总。backend 包括完成等待，不是纯磁盘时间；各阶段
计量大小/样本不同，不把它们直接相加当成同一请求。双核未显示读取阶段改善，
继续保持默认单 Reactor；修复保留以支持显式多核配置及安全失败退出。

运行时观察到双核三个 OSD 即使空闲也各约 200% CPU（SPDK busy polling）。
性能退化与额外 CPU 竞争相符，但未采集本轮 C++ perf，不能证明这是唯一根因。
下一项优先验证已测到的响应复制成本，利用原生 Protobuf 零复制输出流与
系统 scatter/gather API，避免自定义 Protobuf 编解码、取消校验或弱化持久化。

完整故障恢复和最终 JuiceFS 集成门禁尚未完成，不能仅凭启动负向测试宣称
这些门禁通过。

后续真实故障门禁暴露存活 Primary Reactor 的 TCP 回调重入自锁，并已获得
符号化 GDB 栈；根因、修复和复测进度单独记录在
[TCP 失败回调死锁记录](tcp-failure-callback-deadlock-20261010.md)。
该缺陷不是双 Reactor 启动修复，也不把故障测试失败隐藏在性能结果里。
