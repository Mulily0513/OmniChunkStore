# OmniStore Docker 部署

Docker 部署目录只负责运行 OmniStore 基础集群，不包含 JuiceFS、集成测试和性能测试。
测试基础设施位于 `tests/infrastructure/`，由测试类别按需叠加。

## 目录结构

```text
deploy/docker/
├── compose/runtime.yml
├── config/examples/docker/
├── images/omnistore-build.Dockerfile
└── README.md
```

`compose/runtime.yml` 是基础运行入口，包含 Monitor、OSD、管理客户端、网络和
数据卷。当前配置面向 Docker Desktop 学习环境，使用 TCP RPC 和 SPDK io_uring 文件
后端；它不代表生产环境的 NVMe/RDMA 部署方式。

## 编译

在 OmniStore 仓库根目录执行：

```bash
docker compose -f deploy/docker/compose/runtime.yml run --rm build
docker compose -f deploy/docker/compose/runtime.yml run --rm omnistore-build
```

源码通过 `/workspace/OmniChunkStore` 挂载到容器，编译产物写入仓库的 `build/`，外部
依赖和 Go 缓存使用 Docker volume 复用。

## 启动基础集群

```bash
docker compose -f deploy/docker/compose/runtime.yml up -d \
  omnistore-monitor-1 omnistore-monitor-2 omnistore-monitor-3

docker compose -f deploy/docker/compose/runtime.yml up -d \
  omnistore-osd-1 omnistore-osd-2 omnistore-osd-3

docker compose -f deploy/docker/compose/runtime.yml ps
```

配置样例位于：

```text
deploy/docker/config/examples/docker/
├── omnistore-monitor-cluster.json
├── omnistore-client.json
└── omnistore-osd-{1,2,3}.json
```

停止开发集群：

```bash
docker compose -f deploy/docker/compose/runtime.yml down
```

## 启动 JuiceFS Demo

从 [JuiceFS 仓库](https://github.com/Mulily0513/juicefs/tree/omnistore-integration/integration/omnistore)
运行 `make omnistore.demo`，复用这里的 `compose/runtime.yml`。停止和保留测试卷的
方式见该入口的输出。

## 配置和硬件边界

OSD 配置中的 `bdev_type` 只接受 `uring` 或 `nvme`，不使用或回退到 AIO。默认使用
`uring`，并为每个 OSD 创建独立的稀疏测试文件。macOS Docker Desktop 可以用于
功能学习和 TCP 路径验证；真实 NVMe 直通、RDMA 和生产性能测试需要 Linux 主机
及对应设备。

## 测试环境

不要在这里加入测试专用服务。测试脚本会把本文件作为基础 Compose，再按测试类别叠加：

```text
tests/infrastructure/common/compose/build-cache.yml
tests/infrastructure/common/compose/omnistore-test-cluster.yml
```

`common/` 提供跨进程测试共用的集群和运行时。JuiceFS 的测试容器和 Redis 由 JuiceFS 仓库的覆盖文件提供，不是原生存储部署的依赖。

Compose 的每个 ChunkServer 容器使用原有单 OSD 配置，让 OSD 前台运行并随容器接收停止信号。多盘部署时，为每个容器分配独立设备、状态目录和 CPU。若容器位于同一物理机，用相同的 `osd_host` 保持 Monitor 的主机故障域一致。宿主机节点配置的启动方式见 [部署文档](../README.md)。
