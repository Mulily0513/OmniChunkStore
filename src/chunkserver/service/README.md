# ChunkServer 控制面与数据面

```text
service/
├── controlplane/
│   ├── controlplane.h / controlplane.cc
│   └── monitor_client.h / monitor_client.cc
├── dataplane/
│   └── dataplane.h / dataplane.cc
├── CMakeLists.txt
└── README.md
```

- OSD 负责依赖组装、启动及有序关闭。
- ControlPlane 负责 UUID 注册、启动上报、ClusterMap 和本地 PG 协调。ClusterMap 和每个 Pool 的处理进度由控制面 SPDK 线程独占。Pool 版本在同批 PG 操作全部成功后推进。失败时保留已应用版本，由下一轮拉取重新协调。
- MonitorClient 只负责编排 gRPC 请求、连接、故障切换和完成分发。阻塞的 gRPC 工作在独立线程执行，RPC 对象与原请求的回调一起完成或取消。UUID 和 Boot 按稳定的身份重试，成员变更状态回报在 RPC 结果不确定时将失败反馈给 PG。
- DataPlane 保留原 Protobuf 服务适配，数据 IO 直接交给 PG Manager，PG 管理 RPC 交给 ControlPlane。Leader 查询由 PG Manager 在对应 Shard 读取，地址解析读取不可变 OSD 视图。WriteRing 的 Registry 归 Transport，按保护域和实际连接校验租约。

DataPlane 同时接入客户端和 Peer OSD 的 RPC，PG Manager 按 Shard 分发。PG、LocalStore、Transport 及 Runtime 均向下提供能力。PG 通过已有事件回调与 ControlPlane 交换状态。OSD 停机时先关闭新的 ClusterMap 应用及 RPC 接入，排空已分发请求，再注销 WriteRing 并等待控制面操作完成。MonitorClient 结束后依次关闭 PG、连接和本地存储。

## OSD 资源与生命周期

一个 OSD 进程管理一个主数据设备。每个 OSD 数据核心对应一个 Shard，一个 Shard 承载多个 PG。PG 在其所属 Shard 上执行，遵循 Shared-Nothing 线程模型。

启动时依次初始化 Runtime、加载 LocalStore 与持久化 UUID、向 Monitor 注册并取得 OSD ID、启动并恢复 PG、启动各 Shard 的 RPC 服务、上报 OSD 就绪。mkfs 初始化同一个主设备，写入 Shard 布局后退出。

关闭时停止各 Shard 的 RPC 接入并等待已分发的请求完成，然后停止观测上报、Monitor Client、PG 和连接缓存。LocalStore 关闭后退出 Shard 与 SPDK Runtime。

## OSD 存储配置

当前的 OSD 把对象数据和日志数据放到一个磁盘里，使用一个 bdev 设备。OSD 只接受 `uring` 和 `nvme`，会明确拒绝 AIO 配置或 AIO 初始化状态，不会自动切换后端。后端类型通过 OSD JSON 配置中的 `bdev_type` 指定，磁盘或文件路径仍通过 OSD 数据目录下的 `disk` 文件指定。

```json
{
    "bdev_type": "uring"
}
```

- `uring`：使用 SPDK io_uring bdev，是当前 Docker 环境的默认后端，要求构建 SPDK 时启用 `--with-uring`，并且运行环境提供 Linux 内核 io_uring 和 `liburing`。
- `nvme`：使用 SPDK 用户态 NVMe bdev，`disk` 文件中填写 PCI BDF，例如 `0000:13:00.0`。

首次初始化 OSD 时，程序会把实际使用的 `bdev_type` 持久化到数据目录；后续启动会校验配置和已初始化类型一致。要切换后端，必须重新初始化该 OSD，不能在已有数据上直接切换。
osd有四个主要的参数：
 -C 指定osd配置文件
 --mkfs  表示要初始化磁盘
 --uuid  可选的osd uuid，仅用于初始化磁盘；省略时由osd自动生成
 --id   可选的兼容参数；正常启动时osd id由monitor根据持久化uuid分配

其中“--mkfs”和“--uuid”只用于初始化磁盘。首次初始化时，osd会将uuid写入blobstore的super blob；后续启动从本地磁盘读取uuid，直接向monitor注册并复用原来的osd id，无需手工申请 OSD ID。

Docker部署中，每个osd使用独立且稳定的`osd_local_dir`保存磁盘路径、后端类型和运行时状态。该目录属于部署实例，不代表monitor分配的osd id。
启动osd之前必须先初始化磁盘，用于在磁盘里初始化一个blobstore。

“-C”指定的配置文件包含三部分，配置monitor、配置 OSD 自身和配置 RPC。关于 RPC 的配置说明，可以参考 `src/chunkserver/transport/README.md`。
Docker 开发环境的配置样例位于
`deploy/docker/config/examples/docker/omnistore-osd-1.json`、
`deploy/docker/config/examples/docker/omnistore-osd-2.json` 和
`deploy/docker/config/examples/docker/omnistore-osd-3.json`。
使用其他环境时，应通过 `-C` 指定对应环境的 OSD 配置文件：

- **osds**  
    OSD 节点配置数组，里面可以包含多个 OSD,每个osd都是“osd_id”和磁盘的键值对 
- **monitors**  
    monitor 名字
- **mon_host**
    monitor地址


### 使用 Nvme 盘

#### 1 Spdk 接管磁盘 

```
sh setup.sh status   //查看磁盘的BDF
sh setup.sh 
```     

`setup.sh` 在 `build/deps_build/spdk-prefix/src/spdk/scripts` 中。

#### 2 配置 json 文件

上一步 `setup.sh status` 获取了磁盘的 BDF，把此 BDF 值作为 json 文件的 traddr 值

`setup.sh status` 的结果，例：

```
Type     BDF             Vendor Device NUMA    Driver           Device     Block devices
NVMe     0000:03:00.0    15ad   07f0   0       nvme             nvme2      nvme2n1
NVMe     0000:0b:00.0    15ad   07f0   0       nvme             nvme1      nvme1n1
NVMe     0000:13:00.0    15ad   07f0   0       nvme             nvme0      nvme0n1
```  


磁盘 `/dev/nvme0n1` 的 BDF 为 `0000:13:00.0`

json文件的实例（部分）：

```json
    "osds": {
        "1": "0000:13:00.0"
    },
    "bdev_type": "nvme",
```

#### 3 启动 OSD
在启动一个新osd之前先要初始化磁盘

初始化磁盘命令：
```bash
build/bin/chunkserver -C /path/to/omnistore-osd.json --mkfs
```

启动osd命令：
```bash
build/bin/chunkserver -C /path/to/omnistore-osd.json
```


### 使用 io_uring

#### 1 配置 json 文件

在 OSD JSON 中设置 `"bdev_type": "uring"`，在 OSD 数据目录的 `disk` 文件中填入设备路径。以下示例使用一个新的、独立的稀疏文件：

```bash
scratch=$(mktemp -d)
truncate -s 2G "$scratch/device.img"
printf '%s\n' "$scratch/device.img" > "$scratch/disk"
```
将配置中的 `osd_local_dir` 指向 `scratch` 对应的实际目录。
#### 2 启动 OSD
在启动一个新osd之前先要初始化磁盘

初始化磁盘命令：
```bash
build/bin/chunkserver -C /path/to/omnistore-osd.json --mkfs
```

启动命令：
```bash
build/bin/chunkserver -C /path/to/omnistore-osd.json
```
