# Immutable 大块读取 CPU 调度试验（2026-10-10）

## 已验证的动机

13:24 有效对照中，大文件读取 Omni 1455.40 MiB/s、RADOS 2704.74 MiB/s。
服务端完整 4 MiB 样本：backend_io 6.818 ms（含完成等待）、checksum 2.653 ms、
response_copy 0.645 ms、TCP response_serialize 0.0118 ms。
实际源码确认校验和响应复制都在 SPDK owning thread 同步执行，可能推迟
其他已完成 I/O 的回调。指标不能证明全部 backend_io 都是盘时间。

同一原生 ARM64 build 镜像、同一 CPU 0，OpenSSL 3.0.2、4 MiB block、2 s：

| 模式 | SHA-256 bytes/s |
| --- | ---: |
| 默认，OPENSSL_armcap=0xff | 2891972610 |
| 显式禁用加速 OPENSSL_armcap=0 | 520599540 |

ChunkServer 动态链接同一 libcrypto.so.3，CPU 暴露 sha2/sha3/sha512。
因此否决“未启用硬件 SHA”假设，不更换哈希算法或关闭校验。

## 候选实现与不变量

- 复用现有 Boost.Asio thread_pool；每 OSD 进程两个 CPU worker，最多 64 个
  accepted task（包含执行中任务），没有每 PG 创建线程，也不引入新依赖。
- 静态初始化早于 SPDK Reactor affinity 设置，worker 继承进程允许的 CPU。
  仍是 1 Reactor/OSD，但增加了可并行的 CPU worker；不能声称 CPU 成本不变。
- 小于 1 MiB 继续同步；大块完整 SHA-256 和响应复制在 worker 执行。
  pool 饱和/任务分配失败/注册 poller 失败时同步回退，绝不省略校验。
- 每个 task 用 release/acquire 发布完成；原生 SPDK poller 在 owning thread
  收尾，避免跨线程 send_msg 在资源不足时丢失回调。
- PG/BlobStore、读 pins、SPDK buffer 释放、Closure.Run 均在 owning thread。
  protobuf response 在 worker 独占填充，完成前不发送、不释放 request/response。
- stop 先 freeze，等待 readers/busy/replica_busy 清空，才关闭对象和 config blob。
  read pin 包括后端 I/O 和 CPU 阶段；不能因卸载而提前释放异步任务的数据。
- 未改协议、磁盘格式、Write/Flush/fdatasync、全部固定副本 ACK、墓碑或 ID 不复用。
- 新增有界 stage：checksum_queue_wait、cpu_completion_wait；checksum 和
  response_copy 本身仍单独计时，不把队列耗时伪装成哈希耗时。

## 验证与冻结版本

候选 ChunkServer：`6ea2102035650014a3ae28a0803925fd6c32d44c00737cc8689f151512d4fed3`
（build/bin/chunkserver-read-workers-candidate）。
基线：`16f37596b7d7a1fe09e478bfea82555eb4c6abeeb9b8b4223be0afe95e150222`
（build/bin/chunkserver-before-read-workers）。
固定 JuiceFS：`55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`。

定向 test_immutable 和 test_read_workers 通过；worker 单测 ASAN/UBSAN 通过，
验证并行执行、队列饱和拒绝及 shutdown drain。它不代替真实 PG 停机/故障恢复。
初次编译误用了不存在的 chunkserver target，随后改为 omnistore-chunkserver；
新增 unit target 需在 CMake 重生成后单独启动新的 make，已完成。

B/A/B 已完成，使用同一 8 PG/3 副本/4 connections/4 threads、256 MiB 大文件、
1000×128 KiB 小文件、cache-size 0、24 GiB OSD 参数；普通轮次关闭 pprof/SDK metrics。
不改运行中的脚本或二进制；前一轮清理后才切版本。
没有拉取/构建镜像，未触碰用户容器。

| 项目 | B1 174335-37557 | A 174502-38694 | B2 174626-39738 |
| --- | ---: | ---: | ---: |
| 大文件写 MiB/s | 353.82 | 395.54 | 354.66 |
| 大文件读 MiB/s | 1544.70 | 1735.52 | 1772.38 |
| 小文件写 files/s | 505.9 | 468.7 | 486.7 |
| 小文件读 files/s | 2303.6 | 2251.8 | 1651.8 |
| Stat files/s | 16733.3 | 21673.5 | 16809.0 |
| Put ms/op | 17.51 | 16.40 | 17.50 |
| Get ms/op | 2.20 | 2.57 | 2.35 |

上述目录均以 `tests/results/20261010-` 开头，有 success marker；临时集群均已清理。
B 两轮平均大读 1658.54 MiB/s，低于相邻 A 1735.52；小读平均 1977.7，
也低于 A 2251.8。不只挑选 B2 大读最佳值，当前没有理由接受 B 为有效优化。

相邻 A 的 4 MiB 服务端阶段均值：backend_io 5.648 ms、checksum 2.717 ms、
response_copy 0.717 ms。B1 为 3.635 / 2.877 / 1.452 ms，另有入队等待
0.818 ms、回 owner 等待 0.257 ms。I/O 完成等待下降，但复制变慢且引入调度等待；
阶段数据不等于独立磁盘服务时间，也不能相加后直接当作端到端延迟。

## C：只卸载校验（未接受）

保持 owning Reactor 上的响应复制，仅大块完整 SHA-256 在 worker 运行；
工作线程不再读写 request/response，也不访问 SPDK 句柄。保留 read pin 和 stop drain。
异步任务、lease 或提交分配失败时通过 RAII 清理 poller，保留同步回退闭包。

冻结 ChunkServer SHA-256：
`c6fa695b84fd181f9edaae2a7d654544055f61e574d666be7aed9b17830f16a1`。
文件 `build/bin/chunkserver-checksum-workers-candidate`。
最终构建后重新运行 test_read_workers、test_immutable，均成功退出。
C/A/C 使用与上组相同参数和固定 JuiceFS，三个测试均成功并完成临时集群清理。

| 项目 | C1 175314-41437 | A 175503-42591 | C2 175645-43750 |
| --- | ---: | ---: | ---: |
| 大文件写 MiB/s | 391.62 | 343.96 | 384.60 |
| 大文件读 MiB/s | 1654.53 | 1546.32 | 1682.11 |
| 小文件写 files/s | 497.9 | 428.6 | 506.3 |
| 小文件读 files/s | 1845.3 | 2185.0 | 1930.3 |
| Stat files/s | 13112.0 | 17726.8 | 7154.5 |
| Put ms/op | 16.29 | 18.58 | 16.31 |
| Get ms/op | 1.96 | 3.07 | 1.82 |

C 两轮平均大读 1668.32，比相邻 A 高 7.9%，但低于前一组同二进制 A 的
1735.52。小读平均 1887.8，比相邻 A 低 13.6%；Stat 波动也很大。小读本身
不进入卸载路径，因此这些结果不能证明线程池直接导致该退化，但不足以接受
“整体性能提升”。大文件读阶段仅约 0.6 秒，后续应延长阶段并重复对照，
而不是挑选各轮最佳值拼出一份结论。

C1 4 MiB 均值：backend_io 3.529 ms、checksum 2.608 ms、response_copy
0.770 ms、checksum_queue_wait 0.764 ms、cpu_completion_wait 0.214 ms。
移出校验减少了 owner 上的连续 CPU 工作，却引入队列/调度开销；当前没有稳定
端到端收益证据。OpenSSL 硬件加速本来已开启，不能用“打开加速”解释优化。

决定撤销本轮实验的 worker、poller、stop drain 及对应专用单测/指标入口，
恢复同步校验路径，保留本记录和冻结实验二进制用于追溯。没有通过关闭校验、
减少固定副本 ACK、跳过持久化或复用已删除 ID 来换取性能。
由于未接受候选，没有把旧基线的恢复结果冒充为 B/C 的恢复验证；B/C 未运行
真实大块在途停机恢复门禁，也不宣称完整集成测试已完成。

撤回后重新构建 omnistore-chunkserver 和 test_immutable，单测成功退出。
产物 SHA-256 精确恢复为
`16f37596b7d7a1fe09e478bfea82555eb4c6abeeb9b8b4223be0afe95e150222`，
与实验前冻结基线逐字节一致。`git diff --check` 通过。
最后一套临时集群及本轮 build helper 项目已执行限定项目的 down -v；
六个用户容器保留，宿主盘剩余约 97 GiB。共享依赖/Go 缓存未清理。
