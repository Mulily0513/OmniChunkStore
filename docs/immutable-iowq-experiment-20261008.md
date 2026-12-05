# Immutable io_uring worker 调度实验（2026-10-08）

## 测量依据

诊断轮 `20261008-000833-73747` 使用容量错误分类修复后的 C 版本。
JuiceFS CPU profile 为 30.15 秒、16.60 秒有效样本：syscall 40.54%、
memmove 17.23%、futex 5.24%。OSD 混合读 backend_io 均值约
1.14–1.43 ms，checksum 约 0.21–0.26 ms。Reactor 与 io_uring
worker 的 `/proc/.../status` 均显示单核掩码。采样轮不计入性能基线。

这些观测支持进一步调查 I/O 完成等待与调度，不足以证明单核 worker
就是全部性能差距的根因，更不意味着可以删除校验或持久化屏障。

## 尝试与撤回

分别尝试 liburing 的取消 worker affinity 注册，以及在 SPDK 的
`spdk_call_unaffinitized` 内显式注册允许的 CPU mask。没有自写调度器，
没有修改三副本 PREPARE/PUBLISH、fdatasync、墓碑或读校验。

| 候选 | run-id | 大文件写 MiB/s | 大文件读 MiB/s | 小文件写 files/s | 小文件读 files/s |
| --- | --- | ---: | ---: | ---: | ---: |
| D，取消注册 | 20261008-001412-75949 | 230.30 | 1287.45 | 329.2 | 1444.7 |
| E，显式注册 | 20261008-001956-78077 | 179.62 | 1293.06 | 351.3 | 1634.7 |
| C，无调度补丁 | 20261008-002129-79231 | 194.71 | 1160.38 | 320.6 | 1691.9 |

运行时 D/E 的 worker 仍只允许 CPU 0，注册未记录失败，但没有证明
实际绑定被改善。上述仅单轮诊断，不构成受控多轮优化收益。
E/C 后续循环停止；`20261008-002304-80410` 在 bench 中中断，无成功
标记，不纳入统计。确认编排进程已退出后，仅清理该 run 的临时容器、
网络和数据卷。正常完成的三轮已由编排器清理。

**两项 worker 调度补丁均撤回。** 源码和缓存 SPDK 源文件均移除对应
实验，重新编译恢复 C 行为；原有 io_uring Flush 实现保留。CMake 保留
Flush patch 文件依赖，避免修改补丁后构建缓存仍链接旧实现。

## 后续调查边界

Linux 6.12 的注册路径与调用线程的 io_uring 上下文有关；必须验证
实际提交线程、注册线程和已有 worker，而不能凭注册返回成功认定生效。
参考原始实现：[register.c](https://github.com/torvalds/linux/blob/v6.12/io_uring/register.c)、
[io-wq.c](https://github.com/torvalds/linux/blob/v6.12/io_uring/io-wq.c)。
目前不能确定是已有 worker、实际提交上下文还是 SPDK affinity 状态
造成观测结果。下一步性能结论使用恢复后的版本与新 RADOS 交替样本，
不混用 10 月 6 日的数字。

2026-10-11 补充：通过最小 liburing 实验和真实 OSD 对照，实际提交期间解除
绑核可以使 worker 掩码变宽，但四轮完整 bench 没有整体收益，已撤回。
它与本篇的注册实验不同，详见 [提交亲和性实验](immutable-submit-affinity-20261011.md)。
