# Immutable 大文件读路径核查（2026-10-11）

## 本轮结论

没有发现当前 JuiceFS bench 存在 1 MiB 请求反复拉取 4 MiB 对象、导致
4 倍读放大的证据。现有 OpenSSL 已启用 ARM SHA 硬件能力，直接换成
已有 ISA-L Crypto 的单对象实现收益很小，暂不增加产品依赖或改变校验。
本轮没有修改产品代码、持久化格式、ACK 或故障恢复语义。

## 真实阶段指标

证据为诊断运行 `20261011-155255-57839` 的三个 OSD 最终 metrics，
按 `operation=read,result=ok,size_class=le_4m` 合并 sum/count：

| 阶段 | 次数 | 平均耗时 |
| --- | ---: | ---: |
| backend_io | 516 | 4540.51 us |
| checksum | 516 | 2419.68 us |
| response_copy | 512 | 652.98 us |
| rpc_queue_wait | 512 | 1781.65 us |
| pg_lookup | 512 | 3.08 us |
| buffer_allocate | 516 | 2.84 us |

四线程各读 512 MiB，存储对象为 4 MiB，预期约 512 次完整对象读取。
客户端请求的 size class、返回数据 size class 与后端校验 size class
都落在 4 MiB 档，次数约 512 而不是 2048。JuiceFS `cachedStore.load`
使用 `Get(key,0,-1)` 读取完整对象，由上层处理 bench 的 1 MiB I/O。
`loadRange` 仍存在，其他随机范围负载可能触发整对象校验的读放大；
不能把此次结论外推到所有范围读取。

这些是整轮、按大小分档的聚合，不是单条请求的 trace。
backend_io 包括从提交到回调的等待与调度，不等于裸盘服务时间；
也不能将这些均值直接相加或据此宣称唯一瓶颈。
额外四次 backend/checksum 与 response 次数不一致，未追溯到具体请求，
不能据此认定丢失响应或重试缺陷。

## 已有第三方 SHA 实现的微基准

使用既有 build 镜像、已安装 `libisal_crypto.a` 和同一动态 OpenSSL 3.0.2，
不拉镜像、不重编服务、不启动存储集群。
CPU 暴露 `sha2`，OpenSSL speed 输出 `OPENSSL_armcap=0xff`；
ChunkServer 的动态依赖也指向同一容器的 `libcrypto.so.3`。

诊断程序先比较空内容、二进制/非对齐输入、SHA padding 边界、
128 KiB 与 4 MiB 的输出，ISA-L 单对象及四对象批量输出均与 OpenSSL 相等。
随后每项运行至少 0.5 秒：

| 对象大小 | OpenSSL | ISA-L 单对象 | ISA-L 四对象批量 |
| --- | ---: | ---: | ---: |
| 128 KiB | 2636.97 MiB/s | 2750.10 MiB/s | 3413.48 MiB/s |
| 4 MiB | 2793.34 MiB/s | 2826.83 MiB/s | 3399.74 MiB/s |

这是热内存、无真实 I/O、无 CPU 绑定的单次微基准，不是 JuiceFS 吞吐。
单对象约 1%–4% 差距可能含运行噪声，不能作为切库收益承诺。
批量有约 22%–29% 吞吐空间，但需要跨请求调度和 flush 策略，会影响尾延迟，
不能把微基准收益直接套到系统，也不能无证据引入新队列。

诊断源码与输出位于忽略的
`tests/results/read-diagnosis/sha-comparison.cc`、`sha-comparison.log`。
## 独立读阶段采样

有效运行 `20261011-162331-65241` 使用相同 OCF 候选，在真实 JuiceFS 挂载点
先写入、fsync 四个 512 MiB 文件，然后四线程 O_DIRECT 循环读取 40 秒。
每次读取 4 MiB 并检查首尾内容。该诊断不是官方 bench 分数，也不是整对象
逐字节验证或故障恢复测试。窗口内没有应用写入；SDK pprof、三 OSD 的
perf 及阶段指标同时采集，吞吐 2214.739 MiB/s。

- C++ perf 30 秒、22245 个样本、lost=0。按 Reactor 线程过滤后，
  libcrypto 可见热点累计至少 32.07%，thread_poll 为 17.74%。
- TCP TX 线程中 `__arch_copy_from_user` 占 72.89%，调用栈实际经过
  `sendmsg → protobuf_frame::write → write_responses`。这是内核 socket
  复制，不应误写成接收或 Protobuf 序列化成本。
- Go pprof 30 秒内 CPU 样本 85.71 秒；runtime.memmove 占 14.60%。
  SDK ReadChunk/CallProto 解码调用链中的 memmove 累计 4.16 秒，约为
  整体 Go CPU 的 4.85%；其余复制还涉及 JuiceFS loadRange 和 FUSE，
  不能宣称修改 SDK 就能消除全部 14.60%。
- 4 MiB 服务端平均 backend_io 2605 us、checksum 1903 us、response_copy
  481 us、rpc_queue_wait 1190 us；SDK response_unmarshal 平均 432 us。
  阶段计数不同、部分等待重叠，不能简单求和视为单请求总延迟。

证据保存在对应结果目录的 `read-result.json`、`read-cpu.pb.gz`、
`read-copy-callers.txt`、`read-perf/*.symbols.txt`、原始 perf data/script、
`metrics-series`、`sdk-read-*.prom` 和 `spdk-read-*`。
SDK 窗口有两次 pool_wait 错误，尚未逐请求区分退出取消和可用性问题；
不将这一诊断当成零错误的产品正确性认证。

### OCF 原生顺序绕过候选：拒绝采用

OCF `rd_total` 不包含 `rd_pt`。默认策略在此窗口内 90360 次原生读取中，
76054 次为 passthrough，约占 84.17%；cacheable 子集的高命中率不能
描述为所有读取的命中率。

运行 `20261011-163617-67065` 仅通过原生 SPDK
`bdev_ocf_set_seqcutoff --policy never` 关闭顺序绕过，仍为 wt、同一二进制
和同样负载。结果 1993.664 MiB/s，比前一诊断低约 10%；backend_io
平均增至 3356 us，两个 OSD 出现明显 cache thrash。三 OSD 的原生
错误和 dirty 计数均为零，但没有速度收益，因此不改产品默认策略。
这是单次 A/B，且新集群的 PG 分布可能不同，不据此认定唯一根因。

前两次诊断 `20261011-161651-63584`、`20261011-162104-64575` 分别因
临时脚本函数不存在/子 shell 清理以及 macOS Bash 3.2 不支持 BASHPID
而无效，均已清理，不计入结果。第一轮无有效负载的两份 perf 大文件
已删除，保留小型日志。第二个有效集群启动时发生用户中断，恢复时先
核实宿主 runner 已终止，再在仍为空的新测试集群完成诊断并定向清理。
目前没有遗留测试集群，未删除用户容器或共享缓存。

下一步优先评估成熟生成器的 owned-buffer 零拷贝解码。必须同时保证
返回数据不再进入 scratch pool、未知字段和错误语义不变；先微基准，
再决定是否值得修改产品。SHA、durable ACK、Flush 和墓碑保持不变。

完整普通模式 RADOS 配对结果见
[JuiceFS 对照报告](juicefs-benchmark-comparison-20261011-1601.md)。
