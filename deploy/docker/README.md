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

根目录提供了一个面向用户体验的本地 Demo：

```bash
make juicefs
```

它会启动三节点 Monitor、三节点 OSD、Redis 元数据服务和 JuiceFS 客户端，
并自动创建默认 Pool 和 JuiceFS volume。启动成功后，按照命令输出进入
`juicefs-client` 容器，在 `/mnt/juicefs` 下读写文件。Demo 数据保存在 Docker
volume 中，停止基础环境不会自动删除数据。

这个入口用于快速体验 OmniChunkStore，不属于集成测试，也不代表生产部署方案。

默认不删除数据卷。确认不再需要本地数据后，才使用：

```bash
docker compose -p omnichunkstore-juicefs-demo \
  -f deploy/docker/compose/runtime.yml \
  -f deploy/docker/compose/juicefs.yml down -v
```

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
tests/infrastructure/common/compose/juicefs-runtime.yml
tests/infrastructure/integration/compose/juicefs-integration-services.yml
tests/infrastructure/performance/compose/juicefs-performance-services.yml
```

其中 `common/` 提供所有跨进程测试共用的集群和运行时，`integration/`、
`performance/` 分别提供自己的测试容器。这样 Deploy 只描述“如何运行 OmniStore”，
测试目录描述“如何验证 OmniStore”。

Compose 的每个 ChunkServer 容器使用原有单 OSD 配置，让 OSD 前台运行并随容器接收停止信号。多盘部署时，为每个容器分配独立设备、状态目录和 CPU。若容器位于同一物理机，用相同的 `osd_host` 保持 Monitor 的主机故障域一致。宿主机节点配置的启动方式见 [部署文档](../README.md)。
