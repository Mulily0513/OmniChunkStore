# ChunkServer 服务与启动

`../osd.cc` 负责启动、组装和关闭。这里的 `osd_service` 负责 RPC 参数及响应适配，`monitor_client` 负责 Monitor 通信、连接和集群视图，`controlplane` 负责 OSD 注册、状态上报和 PG 生命周期协调。

OSD Service 与 ControlPlane 通过 `pg/manager.h` 调用 PG。PG Manager 负责请求路由和分发，PG 内部实现 Mutable、Immutable 和 Raft。PG 通过事件回调通知 ControlPlane，ControlPlane 将 Monitor 的成员变更确认传回 PG。应用层错误码在 `error.h`，内部复制协议专用值在 Raft 模块内。

## OSD 存储配置

当前的 OSD 把对象数据和日志数据放到一个磁盘里，使用一个 bdev 设备。OSD 支持三种后端：`aio`、`uring` 和 `nvme`。后端类型通过 OSD JSON 配置中的 `bdev_type` 指定，磁盘或文件路径仍通过 OSD 数据目录下的 `disk` 文件指定。

```json
{
    "bdev_type": "uring"
}
```

- `aio`：使用 SPDK AIO bdev，作为兼容选项保留。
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


### 使用 Aio

#### 1 配置 json 文件

json 文件的实例(部分)：

```json
    "osds": {
        "1": "/tmp/aiofile"
    },
    "bdev_type": "aio",
```
 
注意：**json 文件里的  `/tmp/aiofile`必须大于 1GB，可以使用 `dd` 出来一个 2GB 的文件**

```bash
dd if=/dev/zero of=/tmp/aiofile bs=1G count=2
```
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
