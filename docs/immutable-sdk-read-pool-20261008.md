# Immutable SDK 读取排队诊断与读池试验（2026-10-08）

## 动机与范围

11:41 三组 Omni / RADOS 对照中，写入领先，读取仍落后。
此前 SDK transport 指标只按 operation 聚合，把 4000 多次小读取和
256 次 4 MiB 读取混在一起，不能据平均值判断大文件瓶颈。

本轮先扩充现有 Prometheus 指标，再做有界连接池实验。
ChunkServer 二进制未变：
`a84d6ee9755053163278659f7fed6688d0fb384e9b52120525aedaabdf763df3`。
无磁盘格式、数据面协议、Raft、Flush 或副本确认策略变更。

## 可观测性补充

- SDK 新增 `omnistore_sdk_object_stage_duration_seconds`，标签仅为
  operation / stage / size_class / result。大小分为 empty / le_256k /
  le_1m / le_4m / gt_4m，与 ChunkServer 的边界一致，没有对象 ID 标签。
- 读取按请求的 range length 分组，包括失败请求；write/put 按 payload
  字节数，控制请求记为 empty，非 protobuf frame 大小。
- 现有 aggregate stage 指标保留。响应头读取和响应体读取分别计时，
  不自行编写计时平台，仍使用 client_golang。
- 响应头等待包含服务端排队 / I/O / 校验 / 序列化等，不是网络 RTT；
  响应体读取也可能与服务端发送重叠。不能将 parent 与 child 重复相加。
- SDK registry 仍由调用方提供，默认不启动 HTTP endpoint。

## 诊断实测

相同工作量：8 PG / 3 副本，4 threads，每线程 256 MiB 大文件、
1000 个 128 KiB 小文件，bench block=1 MiB，format block=4 MiB，
cache-size=0，compression=none，24 GiB / OSD，1 Reactor / OSD。

两轮均开启 SDK metrics、30 秒 Go pprof 和 SPDK 原生快照，
属于诊断轮次，不放入正式 Omni / RADOS 对比。
基线 `20261008-115237-80092` 使用原共享 4 连接；
试验 `20261008-115737-81995` 保持 mutation/control 4 连接，read 独立 16。
两轮均有 success marker 和 all suites passed。
后者运行容器的实际环境已核查为 4 / 16。

| 4 MiB SDK 读取阶段均值 ms | 共享 4 | 独立读 16 |
| --- | ---: | ---: |
| pool_wait | 14.897977 | 0.000489 |
| response_header_read | 13.976483 | 13.725124 |
| response_body_read | 3.881230 | 3.955696 |
| response_read（包含上述读取子阶段） | 17.904234 | 17.738153 |
| response_unmarshal | 1.550976 | 1.558849 |

4 MiB 请求各 256 次；小请求各 4004 次（包括 format 探测）。
小请求 pool_wait 从 0.001651 ms 到 0.000257 ms，
本来就不是主要瓶颈。独立读池消除了大读取的客户端排队，
但没有消除服务端响应等待 / 数据传输 / 解码。
ChunkServer 的 4 MiB backend read 仍约 6 ms，没有在该对照中
出现大幅排队转移；单对诊断不能认证普遍收益。

| JuiceFS bench 诊断项 | 共享 4 | 独立读 16 |
| --- | ---: | ---: |
| 大文件写入 MiB/s | 393.10 | 466.67 |
| 大文件读取 MiB/s | 1566.67 | 1918.50 |
| 小文件写入 files/s | 510.4 | 515.5 |
| 小文件读取 files/s | 2130.9 | 2433.5 |
| Stat files/s | 18490.2 | 18134.8 |
| FUSE ms/op | 0.53 | 0.48 |
| Update meta ms/op | 0.48 | 0.47 |
| Put ms/op | 16.07 | 14.20 |
| Get ms/op | 2.78 | 1.81 |
| Delete ms/op | 1.18 | 1.00 |

Put/Get/Delete 次数均为 4256/4260/4256。写路径没有放宽限流，
因此不把本表写吞吐波动归因于读池。
pprof 两轮 CPU 分别 12.00 / 11.38 CPU-s；分配 2484.69 /
2481.51 MiB，仍以 gogo protobuf 的 bytes 字段解码为主，约 1.5 GiB。
没有把所有 Syscall6 样本都当成网络，也没有宣称读池降低了分配。

## 已撤回的独立读池实验

实验复用原 TCP 连接池，曾增加可选的独立读池和适配层环境变量。
单 endpoint 上限为 mutation/control 4 + read 16 = 20，而非总数 16。
下述冻结复测未确认稳定的端到端收益，因此已完全删除这项 SDK 配置、
双池实现、适配层变量、执行脚本透传及对应专属测试；不留下兼容开关。
当前仍使用原共享 4 连接，唯一保留的是上述大小分组及响应阶段指标。

## 定向验证

实际 Linux 容器执行成功：

```sh
go test -race -count=1 . ./internal/transport/datatcp ./internal/routing
go test -race -count=1 -run 'Test(OmniStore|ParseOmniStore)' ./pkg/object
```

后一命令在旁边 JuiceFS 中运行，清空 live cluster endpoint，
单元测试通过，live 集群用例按既有条件 skip，不冒充真实集成测试。
实验期间覆盖双池上限、取消、mutation 隔离及 Close；这些专属用例随
实验代码删除。最终撤回后重新执行上述两条命令，均退出 0：SDK 根包
1.036 s、datatcp 1.254 s、routing 1.035 s、JuiceFS object 1.408 s。
最终保留的验证覆盖大小 / result 标签分离和边界、getter 字节数、
响应头 / 体事件及既有参数校验、响应缓冲不别名等。

真实 bench 只能说明当前正常路径可用，不代替故障恢复。
在选择最终配置后，仍需当前组合的原卷重启 / 故障及 JuiceFS 集成门禁。
全副本 durable ACK、PREPARED/PUBLISHED 顺序、完整 SHA-256 和墓碑不变。

## 无诊断开销的冻结复测

已按 A/B/B/A 执行，共享 4 为 A、mutation/control 4 + read 16 为 B。
同一批 SDK / adapter 源码，SDK metrics 和 profiling 关闭；
阶段 metrics / 原生 SPDK 快照开启，不重建或拉取 Docker 镜像。
四轮都有 success marker 和 all suites passed，Put/Get/Delete 次数均为
4256/4260/4256。没有在这批试验中重跑 RADOS，不能据此声称超过 RADOS。

| 项目 | A1 共享 4 | B1 读 16 | B2 读 16 | A2 共享 4 |
| --- | ---: | ---: | ---: | ---: |
| run | 20261008-115953-83537 | 20261008-120120-84630 | 20261008-120248-86067 | 20261008-120416-87202 |
| 大文件写入 MiB/s | 468.94 | 374.55 | 462.55 | 455.45 |
| 大文件读取 MiB/s | 1674.16 | 1919.57 | 1206.57 | 1879.96 |
| 小文件写入 files/s | 463.1 | 529.6 | 548.0 | 519.4 |
| 小文件读取 files/s | 2506.9 | 2571.9 | 2462.6 | 2382.1 |
| Stat files/s | 17702.0 | 17760.1 | 20607.4 | 19130.0 |
| FUSE ms/op | 0.53 | 0.51 | 0.47 | 0.50 |
| Update meta ms/op | 0.51 | 0.48 | 0.46 | 0.46 |
| Put ms/op | 14.80 | 16.82 | 13.83 | 14.58 |
| Get ms/op | 2.38 | 1.74 | 2.71 | 2.09 |
| Delete ms/op | 1.11 | 2.21 | 0.98 | 1.03 |
| 4 MiB backend read 均值 ms（260 次） | 5.8616 | 5.2839 | 11.5745 | 4.2492 |

两轮 A 大读取均值 1777.06 MiB/s，B 为 1563.07 MiB/s，B 低约 12.04%。
Get 均值 A/B 为 2.235/2.225 ms，几乎持平。B2 三个 OSD 的大读取
均值分别约 13.127 / 9.464 / 11.655 ms，说明增并发后等待并未消失，
还可能转移到下游；尚不能单凭这些计时确定 I/O、校验或序列化的占比。
小写入部分改善，不据单项选择性保留一个整体不稳定的参数。

结论：大读取客户端排队真实存在，但扩大连接池不是已验证的解决办法。
下一步应测量服务端校验、响应复制 / 序列化与 Reactor 被占用的时间。

实验冻结时 SDK 源 SHA-256（历史记录，不代表当前文件）：

```text
datatcp/client.go       f6a3916b853ef083e0a784e3466fb196f8f6d0896137d5f3a2914cdeeafdddb7
datatcp/proto_client.go a9620177df1ca62e4d63587e51668c16c8fcd87b40755636fea43301b7cca188
metrics.go             2c2f71a2f4886f97a73e9bef5b7f755ecadaa6136369055598d4c39e6440dfaa
client.go              3cbcb2ede55ed611794746ebe139aab1e553289f40a8f3c192c1b765c10f1d29
options.go             61fb50b502b5019eac639dbd6a16a4b617bd447883e27f5a01f7ef012e2a0f85
JuiceFS omnistore.go    6d20e5805da14117a80b8be9748ac3c2d6e232247f5b99abaacc3941944f2792
```

最终 JuiceFS 适配层与本轮开始前逐字节相同：`omnistore.go` SHA-256
为 `67566d9278ba98cf133f2bce699272ca3636b2c6bacf8a591625e0724fa125f6`，
`omnistore_test.go` 为
`2cc3215d970eedc434b5f6313e673215fb7ce25f52859339aee9218134bcc447`。
两轮诊断、四轮冻结试验及定向测试的临时 Compose 项目、数据卷均已清理；
保留用户容器及可复用外部构建缓存，没有拉取或构建新镜像。
