# io_uring 提交时亲和性实验（2026-10-11）

## 结论：机制生效，但候选撤回

在实际 `io_uring_submit()` 外包一层 SPDK 原生 `spdk_call_unaffinitized()`，
能使本机 io-wq worker 使用 CPU 0–10，Reactor 在提交之外仍保持原有单核
亲和性。但是完整 JuiceFS bench 的 S→D→D→S 交错测试没有证明整体收益：
大写均值下降 3.8%，小写下降 3.2%，Put 延迟增加 4.7%。

因此不加入产品的 SPDK patch；缓存 SPDK 源码、安装的静态库及运行二进制均已
恢复，恢复后二进制与原 D 完全逐字节一致。不能把第一轮相对更早基线的涨分
归因于这项改动。

## 最小复现与实际线程验证

本次实测 Docker VM 为 Linux 6.12.5-linuxkit / ARM64，11 CPU、约 23.43 GiB
内存，SPDK 24.05.1-pre / liburing 2.6。不是旧记录中的其他内核。

忽略目录中的 `tests/results/read-diagnosis/iowq-bootstrap-probe.c` 使用原生
liburing 和 libc，临时文件写入 4096 字节并立即 unlink，不启动存储集群。
GCC `-O2 -Wall -Wextra -Werror` 编译通过，五种模式结果如下。

| 模式 | 行为 | 实际 worker CPU 掩码 |
| --- | --- | --- |
| baseline | 主线程固定 CPU 0，直接提交真实 fdatasync | 0 |
| late | 真实 I/O 后注册完整 IOWQ_AFF，再提交 | 0，尽管注册返回 0 |
| early | 先完成 NOP，再注册 IOWQ_AFF，再提交真实 I/O | 0；NOP 后尚无 worker |
| primed | 真实提交及等待期间临时解除绑核，然后恢复 | 0–10 |
| submit-only | 仅实际 submit 期间解除绑核，等待 CQE 前就恢复 | 0–10 |

该实验说明前次“注册返回成功”不等于线程实际使用多核；没有据此断言特定内核
字段就是根因。原始输出在同目录 `iowq-bootstrap-probe.log`。

候选仅在有待提交 I/O 时，用原生 SPDK helper 同步调用原生 liburing submit，
没有新增线程、线程池或调度器，没有修改 SQE/CQE、Flush、校验及复制协议。
S1 的三个真实 OSD 均观察到 io-wq 掩码为 0–10；紧邻 D1 三个 OSD 的 io-wq
仍分别固定在各自 Reactor 核。采样发生在 bench 前的集群就绪阶段，保存为
`submit-affinity-{S1,D1}-workers-osd-{1,2,3}.txt`。

## 受控交错结果

两版共用相同冻结 JuiceFS 二进制、8 PG / 3 副本、每 OSD 1 Reactor、4 SDK
连接/OSD；4 bench threads，每线程 512 MiB 大文件和 1000 × 128 KiB 小文件。
JFS cache-size=0、format block 4 MiB / bench block 1 MiB。显式启用原生 OCF
wt 512 MiB/OSD、64 KiB line，SPDK 内存 2560 MiB、24 GiB 稀疏设备。
未清理宿主全局页缓存，不是冷缓存/裸设备比较；没有 perf/pprof 额外采样。

每轮独立建群并清理后才启动下一轮。四轮均有成功标记及正常退出。

| 顺序/版本 | run-id | 大写 MiB/s | 大读 MiB/s | 小写 files/s | 小读 files/s | Put ms/op | Get ms/op |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| S1，提交解除绑核 | 20261011-213040-21799 | 350.45 | 1619.55 | 379.0 | 2308.7 | 31.25 | 3.76 |
| D1，原版 | 20261011-213213-22888 | 338.36 | 1652.69 | 391.5 | 2241.8 | 31.89 | 3.27 |
| D2，原版 | 20261011-213359-24023 | 355.38 | 1689.73 | 392.6 | 2395.2 | 30.45 | 2.76 |
| S2，提交解除绑核 | 20261011-213528-25074 | 316.64 | 1763.17 | 379.7 | 2447.2 | 34.02 | 2.53 |

均值 D/S：大写 346.87/333.55 MiB/s，大读 1671.21/1691.36 MiB/s，
小写 392.05/379.35 files/s，小读 2318.50/2377.95 files/s，
Put 31.17/32.64 ms，Get 3.02/3.15 ms。大读和小读的小幅改善不能抵消
写入回退，两个样本/版本也不足以作显著性判断。

S1 阶段指标与 D1 比较：4 MiB prepare data_write 40.07/38.28 ms，
data_flush 22.00/24.29 ms；128 KiB data_flush 1.726/1.724 ms，
record_flush 1.085/0.997 ms。上述为三个 OSD 的 sum/count 加权均值，
是完成等待而非纯设备耗时；不能相加当作单请求关键路径。

尤其注意：更早 D 两轮大写仅约 202–205 MiB/s，本次同一个 D 已达到
338–355 MiB/s。没有代码变化也会明显涨分，所以不能使用跨时间的旧低分
作为优化对照。后续 RADOS 对比必须刷新，而不是拿 S1 对比旧 RADOS。

## 构建及安全验证

- D SHA-256：`fdd1f4e1ed36455978ce08c4c0b6c0d365a6ac7984b0743fb4a906a5230d7bcf`。
- S SHA-256：`e29d25a657cfaeef060e722b294c7f17b6a53757c85418cf4282b0095ff136e5`。
- JuiceFS SHA-256：`55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`。
- S 的 `test_immutable`、`test_flush_batcher`、`test_object_xattr` 均通过。
  没有对 S 重跑完整故障恢复门禁，不能借用 D 的门禁声称 S 已验证。
- 首次替换 SPDK `.a` 后，普通增量 build 没有重新链接 ChunkServer，检查哈希
  发现候选仍是 D。随后使用现有 CMake link script 显式重链，并检查最终程序
  中的候选符号和不同哈希后，才开始 S1；四轮数据不包含那次无效构建。
- 撤回只移除本次实验 hunk，重新构建 bdev_uring、安装原生静态库并重新链接。
  最终 `cmp` 确认与冻结 D 相同，原 fdatasync patch 的 reverse-check 通过。
- 没有降低三副本 durable ACK、PREPARED→PUBLISHED、真实 Flush、读 SHA 或
  墓碑要求，没有新增 Multi-Raft 路径，没有修改 JuiceFS 源码。
- 没有拉镜像/重建镜像，私有数据卷随每轮清理，共享依赖缓存保留；宿主空间
  最低约 80 GiB，四轮清理后恢复约 89 GiB。

前次不同的注册实验见 [IOWQ 注册实验](immutable-iowq-experiment-20261008.md)。
本次仅排除了“只要解除 worker 单核就能明显提速”的简单假设，性能目标尚未完成。
