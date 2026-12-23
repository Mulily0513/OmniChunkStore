# OmniStore 部署层

`deploy/` 是 OmniStore 的部署实现层。它负责把已经构建好的 OmniStore 组件
组织成可运行的集群，不负责对象协议、业务逻辑或测试用例。

当前只实现 Docker 部署：

```text
deploy/
├── docker/
│   ├── compose/       # 基础运行 Compose
│   ├── config/        # 部署配置和示例
│   ├── images/        # OmniStore 部署/编译镜像
│   └── README.md
└── README.md
```

未来如果需要 Kubernetes 或 systemd，可以新增对应后端：

```text
deploy/
├── docker/
├── kubernetes/
└── systemd/
```

不要让 Docker 部署依赖测试组件。回归测试、JuiceFS 集成测试和性能测试位于
`tests/`，通过 Compose 扩展复用 `deploy/docker/compose/runtime.yml`。

## 在一个 Linux 节点运行多个 OSD

使用同一个二进制和原有的 `-C` 参数。节点配置用 `local_osds` 声明本机授权的 OSD，配置文件路径可相对于节点配置。每份 OSD 配置需要明确指定绝对路径 `osd_local_dir`、`osd_mem_size_mb` 和设备。设备地址继续从该目录的 `disk` 文件读取。

```json
{
  "startup_timeout_sec": 120,
  "local_osds": [
    {"config": "osd-ssd1.json", "cpus": [2, 3], "numa_node": 0},
    {"config": "osd-ssd2.json", "cpus": [4, 5], "numa_node": 0}
  ]
}
```

CPU 必须在进程的可用 CPU 集内，数量须等于该设备持久化的 Shard 数。配置了 `numa_node` 时，分配的 CPU 必须属于该 NUMA 节点。CPU 按编号排序后对应 Shard。各 OSD 使用独立 SPDK 进程和管理套接字。Metrics 端口以及保存的 RPC 端口须互异。TCP 首次启动时由内核选择 RPC 端口。

先逐盘显式初始化，再启动节点。以下两条 mkfs 命令会初始化对应配置指定的设备，只在确认盘可格式化后执行。

```bash
chunkserver -C osd-ssd1.json --mkfs -S 2
chunkserver -C osd-ssd2.json --mkfs -S 2
omnistorectl -m monitor.example osd register "$(cat /path/to/osd-ssd1/osd_uuid)" node.example:19301
omnistorectl -m monitor.example osd register "$(cat /path/to/osd-ssd2/osd_uuid)" node.example:19302
chunkserver -C node.json
```

注册端口应与每份 OSD 配置的 `osd_management_address` 对应，并可从 Monitor 到达。启动器使用 `posix_spawn` 重新执行同一二进制。各子进程由 Monitor 初始化并启动数据监听后，启动器打印 PID 并退出；通过 `omnistorectl osd list` 检查 Monitor 是否已确认就绪。某个子进程未就绪时，本次启动的其他子进程也会收到 SIGTERM 并按顺序关闭。失败和重启日志保存在各 OSD 目录的 `launcher.log`。停止已启动的 OSD 时，向对应目录 `osd.pid` 指向的进程发送 SIGTERM。再次执行节点启动命令即可打开原设备恢复。

Monitor 默认读到同一台机器上各 OSD 的系统主机名。需要使用稳定的物理节点名时，可以在各 OSD 配置中指定相同的 `osd_host`。节点启动器要求同一份节点配置内的有效主机名一致。

Docker Compose 继续使用一盘一个前台 OSD 容器，保留健康检查、SIGTERM 和容器重启语义。节点启动器会退出，因此不用于承担容器生命周期。在同一物理机部署多个 OSD 容器时，给它们配置相同的 `osd_host`，各自分配独立设备、状态卷、CPU 及端口。共享物理设备所在宿主机需提供共享的设备锁目录视图，避免不同容器将同一设备当作独占设备。

运行 `make integration SUITE=node-launcher` 可在隔离容器中检查双设备启动、进程隔离、重复启动、数据重启恢复和部分启动失败回滚。
