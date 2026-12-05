# Immutable 读取解码与缓冲区复用（2026-10-10）

## 当前版本证据

诊断运行 `20261010-125207-98683` 使用 ChunkServer 16f375，开启 JuiceFS
原生 pprof 和 SDK metrics。运行通过并清理；有采样开销，不能混入普通性能
对照样本。完整原始文件在 `tests/results/20261010-125207-98683/profiles/`。

- `allocs-top.txt`：总采样分配约 2421.07 MB，gogo 反射解码器
  `unmarshalBytesValue` 约 1509.83 MB（62.36%）。
- `cpu-top.txt`：总 CPU 样本 13.55 s，memmove 1.16 s（8.56%）；
  整体 proto.Unmarshal 累计约 0.38 s（2.80%）。分配占比不是 CPU 占比，
  不据此声称去掉分配就能消除 62% 的端到端耗时。
- 已读取实际 gogo v1.3.2 源码：反射 `unmarshalBytesValue` 总是向空切片
  append，不会复用字段已有容量；仅预设 response.Data 并不能解决问题。

## 实现边界

1. 数据面 Go 协议改用当前已依赖 gogo/protobuf 的 `protoc-gen-gogofast`，
   由开源生成器生成 Marshal/Size/Unmarshal；Monitor 生成方式不变。
   schema、字段编号、C++ 协议和网络帧不变；使用 gogofast 而不是会移除
   unknown-field 存储的 gogofaster。生成器从 SDK 的 pinned module 构建，
   不下载 @latest，也不手改生成代码。
2. SDK 原有 ReadAt 复用调用方的目标空间。一个私有 response 的 Reset
   只保留目标 buffer，所有状态/unknown fields 仍按原生 Unmarshal 的语义
   清空；仍由生成式 decoder 校验并复制字节，不借用池化 wire memory。
   原有 ReadChunk 的独立所有权和短读语义保持不变。
3. JuiceFS 仅修改 OmniStore 适配层：Get 仍在返回前完成真实读取及长度检查，
   第一版 B 通过 ReadAt 填充复用 buffer；返回 reader 独占 lease，Close 后才归还。
   开着的另一个 reader 不会被覆盖；错误/短读拒绝路径也归还 lease。
   不缓存对象数据、不跳过网络读取、不减少 checksum/Flush/副本 ACK。
4. bench 支持显式冻结的 JuiceFS 二进制，记录 SHA-256，以避免交错测试时
   源码重新编译改变版本。默认不指定时仍按原有方式构建。

## 定向验证

- SDK `go test ./...` 和 `go test -race ./...` 通过。
- 0/1/127/128/4096/128 KiB/4 MiB 原生编解码；unknown-field 字节往返、
  destination 地址复用、wire 修改不会污染结果、边界 guard、错误状态、
  截断拒绝和下一次 Reset 清理均通过。
- JuiceFS adapter 定向测试及 race 通过，包括并存 reader、部分未读就
  Close、连续双 Close、其他 lease 复用不污染未关闭 reader。
- 首次 adapter 测试错误继承了 Compose 的真实集群 endpoint，但没有启动
  集群，两个 live 测试因 deadline 失败；清空 endpoint 后只运行无集群单测
  通过。这不是真实集群通过结果，后续需另外验证。

ARM64 容器内 `BenchmarkReadReplyDecode`，每次 4 MiB：

| 模式 | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| 原生解码，独立分配结果 | 376632 | 4194309 | 1 |
| 原生解码，调用方提供空间 | 93213 | 0 | 0 |

这是局部 CPU 微基准，不是磁盘/网络吞吐或 RADOS 对照。

## 冻结版本和待完成验证

- A JuiceFS：`c1b896ebe241b179e04b12e8bd8dc78dd9e164204bce798a467b52e4cd94dc43`
  (`build/bin/juicefs-before-read-decode`)。
- B JuiceFS：`289c1d97f1d0b5044ecdab32357aa4bbff7234e26c6e878028315a0947548351`
  (`build/bin/juicefs-read-decode-candidate`)。
- 两边固定 ChunkServer：`16f37596b7d7a1fe09e478bfea82555eb4c6abeeb9b8b4223be0afe95e150222`。
- 8 PG、3 副本、1 Reactor、SDK 4 连接、4 threads，256 MiB 大文件、
  1000×128 KiB 小文件，cache-size 0、无压缩、24 GiB/OSD。

第一版 B/A/A/B 已完成、退出码 0，各临时集群均已清理：

| 项目 | B1 | A1 | A2 | B2 |
| --- | ---: | ---: | ---: | ---: |
| Run ID | 20261010-130120-2051 | 20261010-130254-3299 | 20261010-130418-4430 | 20261010-130543-5456 |
| 大写 MiB/s | 190.25 | 289.67 | 268.67 | 238.82 |
| 大读 MiB/s | 1609.15 | 1738.49 | 1351.46 | 1609.73 |
| 小写 files/s | 411.5 | 401.5 | 390.8 | 422.0 |
| 小读 files/s | 1506.8 | 2115.4 | 2301.8 | 1641.9 |
| Stat files/s | 14106.9 | 16347.4 | 17571.0 | 21075.8 |
| FUSE ms/op | 0.77 | 0.66 | 0.68 | 0.70 |
| Metadata ms/op | 0.49 | 0.52 | 0.54 | 0.56 |
| Put ms/op | 30.41 | 22.03 | 23.16 | 25.08 |
| Get ms/op | 3.18 | 2.18 | 2.75 | 3.08 |
| Delete ms/op | 2.16 | 1.35 | 1.18 | 1.64 |
| bench 报告客户端 Memory MiB | 1065.5 | 117.9 | 107.0 | 996.1 |

每轮 Put/Get 为 4256/4260 次；Delete 为 4256/4256/4256/4223，最后一轮
删除工作量不同，不比较删除倍数。B 的小读下降且内存报告增大，不能接受为
整体优化成功；微基准收益不能替代这个结论。

## 第二版 C：按实际响应扩容和分档复用

发现无界 Get 请求允许 4 MiB，但小对象实际可能只有 128 KiB；预分配整块
与已有 ReadChunk 的按实际返回大小分配相比不合理。新增 Client.ReadChunkInto，
独立传入请求 length 和容量 hint：结果可复用 buffer，也可由原生 decoder
扩容。ChunkAccess/ImmutableChunkStore 的既有接口保持不变；JuiceFS 直接使用
新能力，不建立兼容 fallback，也不把 logical size 当作 physical size 上限。

适配层使用 64 KiB 至 4 MiB 七档池，按 key 的逻辑大小作容量 hint，但无界请求
仍允许完整物理 payload；压缩/加密额外字节不会被截断。超过池档保留上限的
结果不留在小档池中。新增较小 buffer 扩容、真实 RPC ReadChunkInto 和物理
payload 大于 key 中逻辑大小的测试，SDK/适配层 race 均通过。

C 二进制 `259af5dff8829b855d8816e3e77af1d247a5d0d022a3931dff10ee55856b0f7b`
保存为 `build/bin/juicefs-read-decode-sized-candidate`。C/A/A/C 已完成，
每轮成功标记存在、临时集群清理完成，不覆盖 B 的失败样本：

| 项目 | C1 | A3 | A4 | C2 |
| --- | ---: | ---: | ---: | ---: |
| Run ID | 20261010-130843-6809 | 20261010-131010-8023 | 20261010-131136-9174 | 20261010-131301-10304 |
| 大写 MiB/s | 227.49 | 364.77 | 392.25 | 345.52 |
| 大读 MiB/s | 1872.65 | 1379.95 | 1551.92 | 1780.37 |
| 小写 files/s | 423.6 | 468.2 | 427.0 | 499.6 |
| 小读 files/s | 2135.3 | 1978.7 | 1925.6 | 2146.9 |
| Stat files/s | 16655.1 | 12724.0 | 14887.6 | 21489.0 |
| FUSE ms/op | 0.67 | 0.56 | 0.58 | 0.55 |
| Put ms/op | 26.16 | 17.44 | 16.92 | 17.52 |
| Get ms/op | 2.18 | 2.48 | 2.29 | 2.51 |
| Delete ms/op | 1.48 | 1.14 | 1.74 | 1.72 |
| 客户端 Memory MiB | 1049.5 | 112.3 | 118.5 | 916.0 |

大读均值 +24.6%、小读 +9.7%，但大写均值 -24.3%，RSS 仍明显回归。
不剔除较慢的 C1，不将它宣称为整体优化成功，也不混用旧 RADOS 作为同轮比较。

C1 内存报告仍较高，说明不能将 B 的 RSS 增大完全归因于整块预分配。
JuiceFS bench 的 memory 实际来自进程 RSS，不是纯 Go live heap。接下来在
独立诊断运行中采集 heap 和强制 GC 后 heap/RSS，区分活对象滞留与尚未回收
的堆。强制 GC 只用于诊断，不加入普通 benchmark 掩盖内存问题。

诊断 `20261010-131509-11774` 完成并清理：GC 后采样堆约 718.66 MiB，
JuiceFS 原生 Alloc0 池约 337.19 MiB、适配层 read 132.61 MiB、Put 88.03 MiB、
protobuf Buffer.grow 92.21 MiB、RPC response scratch 40.09 MiB。
RSS 前后约 1077.3/1079.0 MiB，单次 GC 没有消除高 RSS。
原始未 GC heap 是上次 GC 的采样快照（约 288.62 MiB），不能相减声称
GC 增加了存活内存；本轮未 GC allocs 差分也未涵盖最终完整分配。
诊断脚本补采 GC 后 allocs，以便后续生成完整分配差分。

C 的真实 SDK 恢复门禁已通过：`20261010-131645-13012` 验证副本失联拒绝 ACK、
三 OSD crash/restart 后数据与 tombstone、4 MiB ReadChunkInto 小 hint 扩容和
足容量地址复用，以及跨后续 RPC 不污染结果；`20261010-131847-13851` 验证真实
ENOSPC 后 236 个 durable ACK 与 tombstone 恢复；
`omnistorage-startup-20261010-131952-13007` 验证两 Reactor iobuf 不足退出码 244
及同设备重开。退出码 244 是负向场景期望值，不是门禁失败。

## 第三版 D：显式限制闲置缓冲区

根据 C 的实际 heap，适配层 Put 和七档 read 闲置池各最多保留四个 lease，
超过上限直接交还 GC；Close 不等待，不影响在用 reader 独占所有权。
SDK wire 闲置池最多保留 connections-per-OSD 个 buffer，每个上限 8 MiB，
不再随 sync.Pool 的 P 数量或 GC 频率增长。RPC 先取得连接准入，再编码，
排队请求不提前持有完整 encoded object。网络帧、完整读取、ACK 与 Flush 不变。

SDK 全部 race 和 adapter 定向 race 通过；新增排队取消不编码、闲置容量上限测试。
D 冻结 SHA-256：`35c59a23efc74f76e22061b3b239393e892793fe533586a0f400264fbd56cf9c`，
`build/bin/juicefs-read-decode-bounded-candidate`。
诊断运行 `20261010-132149-14767` 无效：bench 输出完成后，脚本报 unexpected
EOF，整个 make 退出 2、没有成功标记，最终 profiles 未采完整。原因是执行
绑定挂载的脚本期间修改了该文件，Bash 继续读取时偏移发生变化；这是测试
操作失误，不是存储协议错误。临时集群已清理，不将这轮列为有效对照或成功。
该轮已输出 RSS 991.7 MiB，说明显式限制自己池的 idle 数仍不足以解决全部 RSS。

## 第四版 E：撤回适配层读池

不继续用更多缓存掩盖数据路径：JuiceFS adapter 恢复原有 eager ReadChunk，
每次由原生生成 decoder 按实际响应分配独立 bytes，Close 释放引用。
撤回读池及其容量 hint 逻辑，压缩额外字节仍完整读取。SDK ReadAt/ReadChunkInto
调用方缓冲区能力保留并独立验证，Put 的四个 idle lease 上限和 RPC 编码准入
改进保留。相较 C 不改 ACK/Flush/checksum/副本或存储模式。
E 冻结 SHA-256：`55e84aa99b130b2420e87baf5515be23dbd5b1b726906299c89dea0f4a03a40c`，
`build/bin/juicefs-native-decode-candidate`。适配层定向 race 通过。
同轮 RADOS/Omni 对照已完成并清理，见
[13:24 对照报告](juicefs-benchmark-comparison-20261010-1324.md)。
普通 bench 的终点 RSS 172.9 MiB；独立诊断 `20261010-132659-17662` 的终点
170.1 MiB，原生 pprof GC 后 live heap 39.48 MiB。诊断记录 RSS 在采集前后
132.4/83.7 MiB，但进程 VmHWM 约 983.1 MiB，仍存在瞬时峰值；不将 bench
终点的 172.9 MiB 宣称为全程峰值上限。

修正后的 allocs 差分约 2708.77 MiB，其中 ReadReply.Unmarshal 1521.13 MiB，
说明撤回读池后仍有响应 bytes 分配；不再声称已经消除整个 Get 路径的分配。
CPU profile 原生 ReadReply.Unmarshal 累计约 0.15 s / 12.68 s（1.18%），
不能把 56.16% 分配占比当成同等 CPU 收益。

E 使用当前 SDK/RPC 准入代码的新恢复门禁也完成：
`20261010-132833-18892` 中缺副本拒绝 ACK、三 OSD crash/restart、ReadAt/
ReadChunkInto/墓碑恢复均实际 PASS；`20261010-133030-19451` 实际 ENOSPC 后
236 个 ACK 和 tombstone 恢复 PASS；
`omnistorage-startup-20261010-133134-18887` 的真实 iobuf 不足返回预期 244，
同设备两 shard 成功 reopen 并正常 shutdown。
所有项目的临时容器、卷、网络均已清理，原有六个用户容器未动。
完整 JuiceFS 集成门禁尚未在最终优化组合上重跑。

全面超过 RADOS 的目标仍未达到。
