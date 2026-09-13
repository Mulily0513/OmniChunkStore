# Go SDK Docker 集成测试

这里放需要真实三 Monitor + 三 OSD 集群的 Go SDK 测试，不和 SDK 的纯单元测试、
Fake TCP 协议测试混在一起。

目标流程是：

```text
Write -> Read -> Stat -> Delete
                  |
                  +-> Monitor/PG Leader 切换后重试
```

当前 Go SDK 已经可以通过 Monitor gRPC 获取路由，并通过 OSD 统一的 Protobuf RPC
执行 `WriteAt`、`ReadAt`、`Stat` 和 `Delete`。Go 端当前使用 TCP 承载统一的数据面
RPC，C++ 端可以选择 TCP 或 RDMA；SDK 内部 Fake Monitor/Fake OSD 测试以及
真实 Docker E2E 都覆盖了这条链路。真实 E2E 使用当前 Docker 中的三 Monitor + 三 OSD
集群，`Stat` 读取服务端实际返回的对象大小。

默认运行会跳过，不影响现有基线：

```bash
./tests/integration/omnistore/sdk/go/run.sh
```

使用下面的命令显式执行：

```bash
OMNISTORE_GO_SDK_E2E=1 ./tests/integration/omnistore/sdk/go/run.sh
```
