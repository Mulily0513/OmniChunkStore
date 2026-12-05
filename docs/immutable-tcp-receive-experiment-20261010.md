# Immutable TCP 收包实验（2026-10-10）

## 假设与结果

服务端读完 header 后分别 recv service、method、body，Go SDK 则一次 writev
发送完整帧。实验仅合并后三段为一次 read_full，复用现有 MSG_WAITALL/短读处理，
不改协议、磁盘格式、校验、Flush、固定必需副本 ACK 或墓碑。

候选 SHA-256 `ff628c420cb3f327f8773d31d8dfac395617ab43749bd05c26ecce3b983f446f`，
基线为 1 ms Monitor 定时 poller 版本
`b085ad059ad336293404d738ee7e39bdd2c8352f6b49020515052e8c910b847d`。
固定 JuiceFS `55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`。

8 PG、3 副本、每 OSD 1 Reactor、SDK 4 连接、24 GiB 稀疏设备；4 threads，
512 MiB 大文件、1000 个 128 KiB 小文件/线程、JuiceFS cache-size 0。
关闭 perf/pprof/SDK metrics，保留常驻服务端指标和 SPDK 快照。
依次跑候选/基线/候选，三轮均完整成功并清理前一套私有数据后再运行下一套。

| 项目 | 候选 B1 184005-62647 | 基线 A 184138-63889 | 候选 B2 184309-65062 |
| --- | ---: | ---: | ---: |
| 大文件写 MiB/s | 224.74 | 342.90 | 256.69 |
| 大文件读 MiB/s | 1739.02 | 1790.16 | 1826.57 |
| 小文件写 files/s | 364.6 | 411.0 | 416.7 |
| 小文件读 files/s | 2235.5 | 2400.5 | 2439.7 |
| Stat files/s | 18410.9 | 18453.4 | 17929.0 |
| Put ms/op | 46.36 | 31.61 | 40.13 |
| Get ms/op | 4.84 | 3.45 | 3.73 |

完整结果在上述 `tests/results/20261010-.../test-suite.log`，运行日志为
`tests/results/coalesced-read-{b1,a,b2}.log`。两候选平均小读 2337.6，低于基线
2400.5；大读平均 1782.795 也没有改善，大写均低于基线。不凭理论上减少两个
recv 就认定端到端更快，也不挑选 B2 的最佳项。因此撤回合并收包实现。

阶段指标同样没有稳定下降：各 OSD 混合 request_frame_read 均值 B1 约
128–140 us、A 152–161 us、B2 148–153 us。它混合大对象复制写、读请求与
控制 RPC，不能当成小读专属耗时。小读 backend_io 均值约 B1 387–405 us、
A 300–309 us、B2 264–288 us，显示相邻轮次的 I/O 完成等待也存在波动。
这支持收紧下一轮采样范围，而非凭混合平均值继续改传输协议。

## 验证与保留内容

候选 `test_tcp_server`、`test_tcp_client`、`test_protobuf_frame` 全部实际成功。
新增的连续帧、逐字节分片、二进制名字、截断帧 EOF、超长 header 拒绝用例保留；
同时原来的响应所有权、乱序完成、慢读端和停止后 completion 测试仍通过。
没有把正常 benchmark 当成故障恢复验证，未对已撤回候选跑完整恢复矩阵。

下一步使用 Linux pthread 原生线程名区分 omni_tcp_rx/tx/accept，perf 使用
`PERF_TARGET_KIND=thread` 对选定 TID 采样，排除主动忙轮询的 Reactor。
仅增加线程名和原生 perf 参数，不自制 profiler，也不改变 I/O/复制语义。

三套性能集群和首个 build helper 的私有卷已清理，用户容器与共享缓存保留；
宿主可用约 97 GiB，没有拉取/重建镜像。

## TCP 线程专项诊断

保留的是原版收包逻辑，附加原生 pthread 线程名。冻结 ChunkServer：
`1fd05d2bb5ee3db96859db73300cf401f676c00bca65b93d524fe52f386daca0`。
重新构建后的 test_tcp_server（含新增用例）实际通过，未改复制/磁盘语义。

第一轮 `20261010-184814-66605` 的 bench/Go profile/SDK metrics 成功，但原生
采样初次误用 Docker init PID；纠正为 docker top 中的 reactor PID 后，采集
已接近负载结束且 perf data 没有有效样本。未单独证明零样本的全部原因，
不据此断言 TCP 没有成本。
旧脚本会在这种情况下退出 0；现在检查 report 的实际样本行，空报告明确失败。

第二轮 `20261010-185131-68620` 从实际三个 OSD 进程 29424/29758/30086
采集 40 秒、199 Hz、cpu-clock/DWARF；原生 perf 捕获 24157 samples、lost 0，
报告一次 out-of-order event 警告。按 omni_tcp_rx/tx 过滤分析，保留 Reactor
原始数据，过滤报告使用 `--percentage relative`，避免拿全进程分母隐藏热点。
原始 perf 数据约 197 MiB，位于 `tests/results/tcp-process-filter-profile/`。
同目录的 tcp-rx.top.txt、tcp-tx.top.txt 分开分析接收与发送，不混为同类线程。

接收线程 flat CPU 样本中约 48.87% 是 __arch_copy_to_user，15.70% 位于 libc
0x9ac8c。保留调用栈显示后者落在 std::string::_M_replace /
InlineGreedyStringParser / put_request 或 immutable_replica_request 解析链。
反汇编显示该地址是成组 load/store 的复制循环，不是关闭 SHA 校验的理由。
这些是混合写入/复制负载的接收线程 CPU 占比，**不是小读端到端延迟占比**；
也不能把线程内 48.87% 宣称为整个 OSD 或整个系统 48.87%。发送线程样本较少，
热点分散在内核 TCP/网桥路径，不据此宣称已确定唯一瓶颈。

第二轮 SDK 小读（le_256k，4004 次）的均值：

| 阶段 | ms |
| --- | ---: |
| pool_wait | 0.000787 |
| request_marshal | 0.000826 |
| request_write | 0.024385 |
| response_header_read | 0.664987 |
| response_body_read | 0.047882 |
| response_unmarshal | 0.019924 |

服务端小读 backend_io 各节点约 0.326–0.337 ms，checksum 约 0.053–0.071 ms；
混合 read rpc_dispatch 约 0.143–0.434 ms。后者还混合大小和 Reactor 完成调度，
不能直接相加为一次小读延迟。下一步应拆分排队与 I/O 完成等待，不盲目扩大
连接池，不把写入 protobuf 拷贝热点当作小文件读瓶颈。

该诊断 bench 及 all suites passed 成功，但开启 perf/pprof/SDK metrics，
成绩不纳入无采样性能排名。本轮没有稳定的端到端性能优化被接受，目标仍未
达到。未执行完整 JuiceFS integration 或完整故障矩阵，不挪用旧恢复结果。

最终确认五轮临时性能项目的私有卷全部清理，原生 perf helper 已删除，
没有残留 make performance/perf record 进程。保留六个用户容器、共享缓存和
可追溯的诊断文件；未使用全局 prune 或删除用户数据。
