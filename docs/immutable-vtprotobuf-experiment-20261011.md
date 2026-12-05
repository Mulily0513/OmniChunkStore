# Immutable SDK 原生零拷贝解码实验（2026-10-11）

## 决定：撤回，不纳入产品

独立采样确认 SDK 解码复制占 Go CPU 约 4.85%，因此验证成熟生成器的
owned-frame 解码，而非手写 Protobuf 解析器或关闭校验。候选在部分轮次
改善大读，但五轮交替 bench 没有稳定改善整体性能，小写中位数下降，
因此撤回本轮 SDK、模块依赖、生成工具和专用单测改动。
既有用户/此前工作区改动均保留；服务端二进制和持久化协议从未修改。

## 候选设计与门禁

采用 [VTProtobuf 官方生成器](https://github.com/planetscale/vtprotobuf)
v0.6.0 与 Protobuf APIv2 v1.31.0，保留原 schema、字段号、未知字段和
FRTC 帧。普通回复原生复制解码，ReadChunk 的回复显式移交接收帧所有权，
之后不再放回 scratch pool；ReadChunkInto 继续复制到调用方缓冲区。
连接在完整帧接收后仍可复用，和接收内存的生命周期分开管理。

候选通过 SDK 全包单元测试和 race：多次 RPC、GC 和 Close 后已返回的数据
不变；native 重复/乱序字段、未知字段、截断输入、负状态码、调用方容量
不足和容量充足的行为均有检查。没有执行候选的全 OSD 崩溃恢复门禁，
因此不将这些单测称为故障恢复认证。

v0.6.0 的 unsafe string 生成代码要求 Go 1.20，而现有 native build 镜像
是 Go 1.18。仅用已有本地 Go 1.25 镜像扩展临时 build 镜像进行验证，没有
拉镜像、修改产品 Dockerfile或最终升级工具链。v0.5.0 不提供此生成特性，
故未为绕开 Go 版本要求修改第三方生成代码。

## 独立微基准（不是网络吞吐）

先在忽略的独立 module 中验证 native 编解码互通和未知字段。4 MiB
gogofast owned 解码三次为 0.451/0.426/0.429 ms；VT copying 为
0.543/0.642/0.668 ms。VT borrowed 解码只解析字段、没有大块复制，
该极短计时不包含接收帧分配、网络读取或 GC，不能拿其换算出的 MB/s
宣称系统提升。需用实际生命周期管理后的官方 bench 决策。

## 五轮交替的官方 JuiceFS bench

顺序 B1/A/B2/A2/B3。A 为既有原生 gogofast 候选；B 为本轮 VT owned。
每轮全新私有 8 PG/3 副本集群，前一套清理后才启动后一套。沿用
OCF wt 512 MiB/OSD、64 KiB line、1 Reactor/OSD、24 GiB 稀疏设备、
4 SDK 连接/OSD、4 bench threads；每线程大文件 512 MiB、小文件
1000 × 128 KiB；JuiceFS cache 0，format block 4 MiB、bench block 1 MiB。
关闭额外 perf/pprof、SDK metrics 与 native iostat。条件限制同
[既有对照报告](juicefs-benchmark-comparison-20261011-1601.md)。

| 轮次/运行 ID | 大写 MiB/s | 大读 MiB/s | 小写 files/s | 小读 files/s | Put ms/op | Get ms/op | bench 秒 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| B1 / 20261011-170545-72547 | 169.32 | 1310.98 | 287.0 | 1940.4 | 60.36 | 4.46 | 35.2 |
| A / 20261011-170723-74040 | 325.75 | 1681.19 | 403.4 | 2455.1 | 32.84 | 3.25 | 23.9 |
| B2 / 20261011-170852-75376 | 261.50 | 1863.37 | 382.1 | 2681.4 | 40.36 | 4.32 | 25.8 |
| A2 / 20261011-171123-76493 | 345.72 | 1614.61 | 415.0 | 2825.9 | 31.29 | 3.67 | 23.0 |
| B3 / 20261011-171249-77482 | 372.24 | 1862.86 | 381.5 | 2770.3 | 29.87 | 3.07 | 22.9 |

大读中位数 B 1862.86、A 1647.90（两次均值），约 +13.0%；但小写
B 381.5、A 409.2，约 -6.8%，总时间中位数 B 25.8、A 23.45 秒。
不剔除 B1、不只选 B3 宣称成功；这些少量、短时且有波动的 Docker
实验不足以给出统计显著或唯一根因结论。

阶段指标同样显示 B1 的服务端 backend/data flush 等待变长，且 SHA、
response copy 也变慢；服务端完全相同，不能仅凭这一轮断言客户端 codec
是所有回退的根因。尽管如此，没有稳定整轮收益即不足以接受迁移和工具链
升级成本。后续应优先调查已采样确认、占比更高的 Reactor SHA 和发送复制。

## 可复核证据与清理

- 每个运行的 `tests/results/<ID>/test-suite.log`、success marker、metrics
  和 `test.log` 均保留，五轮正常退出并定向删除私有集群和卷。
- `tests/results/vtprobe/bench-{B1,A,B2,A2,B3}.log` 为完整启动/清理记录。
- 候选 JuiceFS SHA-256：
  `b83ab2460c7288fa056696af54308b02a2192310cd0fc594a581969ebd7feb6c`。
- 撤回前完整相关源码含生成代码存为忽略的
  `tests/results/vtprobe/rejected-candidate-source.tar.gz`，SHA-256：
  `2879acf3ca933b7ee9792988a108c9d4b494321ba82f6daa4bbe024e607740a8`。
- `sdk-first-test.log`、`sdk-race.log` 为候选测试；
  `restored-sdk-test.log` 为恢复既有 gogofast 后，在原有 Go 1.18 build
  镜像进行的全 SDK race 测试，退出 0。
- 临时 `omnistorage-build-vtprobe:local` 镜像已删除，可从保留的临时
  Dockerfile 和已有本地镜像重建。未全局 prune、未删共享缓存/用户容器。

本轮没有保留产品代码修改，未降低 SHA、全必需副本 durable ACK、真实
fdatasync、PREPARED/PUBLISHED 顺序或墓碑语义。
