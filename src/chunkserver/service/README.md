# ChunkServer 控制面与数据面

```text
service/
├── controlplane/
│   ├── controlplane.h / controlplane.cc
│   └── pg_lifecycle.h / pg_lifecycle.cc
├── dataplane/
│   └── dataplane.h / dataplane.cc
├── CMakeLists.txt
└── README.md
```

- OSD 负责依赖组装、启动及有序关闭。
- ControlPlane 在管理线程接收 gRPC，持久化 Monitor 任期，并协调本地配置和 PG。
- DataPlane 在每个数据 Shard 注册数据、复制和 Raft 服务。WriteRing 由 Transport 按保护域和连接管理。
- OSD 不发起到 Monitor 的 RPC。Monitor 主动核验身份、下发期望状态并读取实际状态。

## Monitor 主动管理模式

在 OSD 配置中为 `osd_management_address` 配置独立且 Monitor 可达的地址。使用持久化盘 UUID 预注册管理端点；新盘格式化成功后可从 OSD 状态目录的 `osd_uuid` 读取。

```bash
build/bin/omnistorectl -m monitor.example osd register "$uuid" "osd-1.example:19301"
```

Monitor 核验 UUID 和进程启动 ID 后下发 `Initialize`。OSD 恢复磁盘上的 PG 并启动各 Shard 的数据监听器。Monitor 通过 `GetInfo` 和 `GetStatus` 获取端点、Shard 进度和 PG 观察，通过 `ApplyDesiredState` 下发配置和集群视图。SDK 使用 Monitor 发布的 Raft Leader 和所属 Shard 端点直接访问数据面。

管理监听器使用明文 gRPC，应部署在受信的管理网络。旧盘如缺少 `osd_uuid` 文件，应从可信部署记录或盘上元数据取得实际 UUID，不要为生成文件而重新格式化。

累计 I/O 由每个固定核心的 Shard 本地计数，控制面随低频 Shard 探测采样，并在 `GetStatus` 返回进程启动以来的累计值。Monitor 按磁盘 UUID、进程启动 ID 和采样进度计算增量；首个样本和重启后的首个样本只建立基线，过期样本不贡献速率。该指标保留原口径，只计 Mutable Leader 成功的客户端读写，不把 Raft 复制、Immutable 三副本 ACK 或底层设备 I/O 当作客户端操作。各组件原有 Prometheus 指标继续单独维护。

## OSD 资源与生命周期

一个 OSD 进程管理一个主数据设备。每个 OSD 数据核心对应一个 Shard，一个 Shard 承载多个 PG。每个 Shard 的 DataPlane 绑定独立的 PGManager；PGManager 只访问本线程的 PG 注册表。控制面的 PG lifecycle 负责定位、创建、删除、恢复和跨 Shard 管理，按 PG 实例代次防止迟到的管理消息命中新实例。恢复信息由各 Shard 在本线程采集，随后汇总到 ControlPlane。

启动时依次初始化 Runtime、加载 LocalStore 与持久化 UUID、监听管理端口、等待 Monitor 分配或恢复 OSD ID、恢复 PG 并启动各 Shard 的 RPC 服务。Monitor 确认就绪后发布端点。mkfs 初始化同一个主设备，写入 Shard 布局和 UUID 后退出。

关闭时停止管理接入及各 Shard 的 RPC 接入，等待已分发的请求和管理操作完成，再停止 PG 和连接缓存。LocalStore 关闭后退出 Shard 与 SPDK Runtime。

Raft 客户端按目标 OSD 的同编号 Shard 建连。投票、日志复制、快照和批量心跳在该 Shard 的 SPDK 线程上直接查本地 PG，缺失的 PG 返回原有错误。OSD 级路由仅供控制面管理操作使用，不在数据与 Raft 热路径上查询。

Mutable PG 扩容时，Monitor 下发包含旧、新成员列表的期望状态。目标 OSD 在对应 Shard 创建副本，使用旧成员配置启动，因此新副本追赶前不是投票成员。Leader 通过已有的批量心跳探测新副本，不发送建 PG RPC；副本尚未创建时继续探测，不视为复制成功。日志或快照追赶与联合共识仍由 Raft 完成，Monitor 通过 `GetStatus` 获取已提交配置，再发布新的成员列表及确认索引。

在具备 io_uring 和至少六个可用核心的隔离 Linux 环境中，可用 `OMNISTORE_NODE_TEST_SHARDS=2 OMNISTORE_NODE_TEST_MEMBERSHIP=1 bash tests/integration/omnistore/cluster/run-node-launcher.sh` 验证 Monitor 补副本、非零 Shard 的成员确认及变更后数据读回。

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

其中“--mkfs”和“--uuid”只用于初始化磁盘。首次初始化时，OSD 将 UUID 写入 BlobStore 的 super blob；后续启动从本地盘读取 UUID，Monitor 核验后复用原 OSD ID。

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
