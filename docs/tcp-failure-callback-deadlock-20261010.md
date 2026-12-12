# TCP 失败回调重入导致 Reactor 自锁

> 历史记录：本文的故障实验使用旧版固定 Primary 协议。当前 [Immutable V1](architecture/immutable-replication.md) 由客户端直接访问副本。

## 现象与实际证据

性能优化后的故障门禁发现：停止 Immutable PG 的一个必需 Follower 后，
Put 正确失败，但存活 Primary 后续 Stat 一直超时。不能把这种超时当成
“缺副本时安全拒绝写入”而通过测试；存活 Primary 本身必须继续处理请求。

同一 297cec 二进制在四个全新集群复现：

- `20261010-120128-82198`：Mutable 8 PG，Immutable 2 PG，三副本。
- `20261010-120643-83377`、`20261010-121242-84569`、
  `20261010-121914-85771`：诊断缩小到 Mutable 1 PG，Immutable 2 PG。

正常 SDK 用例均通过，但 `TestDockerImmutableUnavailable` 失败，尚未进入
全 OSD 崩溃重启和容量故障阶段。线程名称继承不能判断线程职责；第三轮
确认实际主 Reactor TID 7 位于 `futex_wait_queue`。同步重连指标另记录约
5.005 秒失败，但不能据此把持续锁死归因于重连延迟。

第四轮通过隔离的临时 GDB 工具容器、SYS_PTRACE 采集真实调用栈，未修改
OSD 镜像、未生成 core、未关闭用户容器。符号化证据保存在：
`tests/results/20261010-121914-85771/osd-3-gdb-symbols.txt`。

主 Reactor 调用链：

```text
heartbeat_task / shard_manager::dispatch_heartbeats
  raft_client_protocol::send_heartbeat
    msg::tcp::client::connection::CallMethod
      heartbeat_source::process_response
        raft_client_protocol::remove_connect
          connect_cache::remove_connection
            connection::stop
              connection::fail_pending
                pthread_mutex_lock   <- 自锁
```

## 根因和修复边界

`CallMethod` 在 `_pending_mutex` 锁内检测到连接关闭，直接调用 `done->Run()`。
Raft 心跳错误回调在同一 SPDK 线程内同步移除连接，`stop()` 再调用
`fail_pending()` 获取同一个非递归互斥锁，导致 Reactor 永久阻塞。
另一个关闭竞态分支也在 `_write_mutex` 锁内执行回调，存在重入和 join 风险。

修复两处分支：锁内只修改状态、插入/移出 pending 和写队列；锁外才执行
失败回调。关闭发生在 pending 注册与入队之间时，只允许真正取出 pending
的路径完成请求，避免与 reader/writer 的 `fail_pending()` 重复回调。
没有改为递归锁，没有绕过失败处理，也没有改变 Raft、Immutable 全副本
ACK、校验和、Flush、PREPARE/PUBLISH 或墓碑的语义。

## 验证

新增 `test_tcp_client` 并接入 `make unit`：

- 已停止连接的失败回调同步调用 `stop()`，覆盖真实死锁重入链。
- 实际 Unix stream socket 上提交 pending，然后关闭对端；100 次验证回调
  同步 stop、恰好完成一次以及 reader/writer 正常退出。
- 单测设置总超时，避免旧缺陷挂死整个测试任务。

修复后二进制 SHA-256：
`f037be70ea0e23b166eafee6bb72f4a64b67cc42a1e1826d57bd525e9c7c51e5`。
Release 定向单测通过；同一测试另使用 ASAN + UBSAN、`detect_leaks=1`
编译运行通过。环境/metrics 钩子为测试桩，不将这些测试冒充真实 SPDK
线程或故障恢复门禁。

`make integration-omnistore`（关闭重复镜像/源码构建）完整退出码 0：

| 门禁 | 真实执行结果 |
| --- | --- |
| `20261010-122441-87237`，8 Mutable PG + 2 Immutable PG，三副本 | 正常 SDK 通过；必需 Follower 被 SIGKILL 后仍可访问 Primary、Put 全部安全失败（10.29s）；全 OSD SIGKILL 重启后数据验证通过（4.05s） |
| `20261010-122639-87934`，独立 1 GiB/OSD 容量集群 | 真实 ENOSPC；保存 236 个 durable ACK、拒绝 16 个新 ID；全 OSD 崩溃重启后逐个验证全部 ACK 和墓碑通过 |
| `omnistorage-startup-20261010-122744-87232` | 双 Reactor mkfs、真实 iobuf 耗尽、干净 ENOMEM 退出、同一磁盘两个 shard 重新加载通过 |

各项目完成后其容器、临时数据卷和网络均已清理，磁盘回到约 100 GiB 可用。
这只证明上述实际门禁通过，不代表完整 JuiceFS 集成、所有网络分区或自动
Primary 切换已验证；Immutable 当前依然固定 Primary。
同步 TCP 重连仍可能阻塞 Reactor 数秒，是独立的待优化路径，不宣称已解决。
