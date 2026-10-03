# OmniChunkStore

<p align="center">
  <img src="docs/image/omnichunkstore-logo.png" alt="OmniChunkStore Logo" width="720">
</p>

<p align="center">A high-performance, general-purpose Chunk storage infrastructure for all-flash NVMe systems, built on SPDK NVMe and RDMA data paths.</p>

<p align="center">
  <a href="README.md">中文</a>
  ·
  <a href="LICENSE">License</a>
</p>

## Overview

OmniChunkStore is a general-purpose Chunk storage system for all-flash NVMe environments, with a high-performance data plane built on SPDK NVMe and RDMA. It uses Chunks as the unified data unit and relies on Monitor, Pools, PGs, and OSDs for cluster management, placement, and data services, providing a reusable storage foundation for filesystems, object gateways, archive services, block devices, and other upper-layer systems.

OmniChunkStore focuses on data I/O, replication, consistency, and local persistence within a Chunk boundary. File directories, object names, file metadata, and cross-Chunk transactions remain the responsibility of upper-layer systems, which can use the SDK to map their data models onto Chunks and implement file, object, or block-device semantics.

OmniChunkStore's data-plane capabilities evolved from the open-source [FastBlock](https://github.com/openeuler-mirror/fastblock) project. On top of that foundation, it redesigns and reorganizes the code structure, communication protocols, SDKs, deployment, and testing system.

## Architecture

![OmniChunkStore architecture](docs/image/omnistore-architecture.en.png)

The architecture diagram describes the overall system composition and the relationship between the control plane and data plane. See [Current Status](#current-status) for the supported scope.

## Core Components

| Component | Responsibility | Main technologies |
| --- | --- | --- |
| Monitor | Cluster view, OSD lifecycle, Pool/PG placement, and Leader routing | Go, gRPC, Protobuf, etcd |
| ChunkServer / OSD | Chunk I/O, PG consistency, replication, and recovery | C++, Multi-Raft, Protobuf RPC |
| LocalStore | Maps committed data to local storage | SPDK NVMe bdev; io_uring file backend for development |
| SDK | Provides Chunk access and placement to upper layers | Go SDK |
| Deploy | Reproducible development, testing, and cluster orchestration | Docker Compose |

## High-Performance Design

OmniChunkStore's high-performance data plane is built around two core paths: user-space RDMA networking and SPDK NVMe user-space local I/O.

![OmniChunkStore high-performance data plane](docs/image/omnistore-data-plane.en.png)

See the [high-performance data-plane overview](docs/omnistore-data-plane.en.html) for the three-node data path and how RDMA and SPDK bypass the general-purpose kernel networking and storage paths.

| Layer | Design | Purpose |
| --- | --- | --- |
| Data API | Chunk-oriented API | Keeps the request path small and avoids coupling filesystem semantics to the OSD |
| Placement and concurrency | Pool / PG sharding | Processes different PGs independently and isolates placement and data paths |
| Local I/O | SPDK Reactor polling + SPDK NVMe bdev + QPair | Reactors poll I/O completions and use a user-space path to access NVMe directly, bypassing the general-purpose kernel storage stack |
| Data-plane network | RDMA verbs + NIC; Protobuf RPC over RDMA; TCP/IP as the general-purpose transport | Connects OSDs through a low-latency user-space network, bypassing the general-purpose kernel TCP/IP path while retaining a general transport path |
| Performance analysis | Metrics, Trace, pprof, perf, and eBPF | Locates bottlenecks across Monitor, networking, Raft, SPDK, and device I/O |

Development/validation and high-performance deployments use different backends:

| Mode | Network | Local storage |
| --- | --- | --- |
| Development/validation | TCP/IP | SPDK `uring` (io_uring) file backend |
| High-performance deployment | RDMA (TCP/IP remains available) | SPDK NVMe bdev + real NVMe |

RDMA provides the OSD-to-OSD data-plane network, while SPDK NVMe provides local OSD I/O. Together they form the all-flash data path and can be tuned independently. Development/validation uses software backends and TCP/IP for reproducibility; it does not represent a production deployment with real RDMA NICs and NVMe devices.

## Data Model

The logical model describes how data is organized and placed:

```text
Cluster
└── Pool       storage policy
    └── PG     placement, replication, and consistency unit
        └── Chunk  logical data unit
```

The runtime model describes which processes and local resources serve the data:

```text
Node
└── ChunkServer process
    └── OSD instance
        ├── PG 1
        ├── PG 2
        └── LocalStore
            └── storage backend
                ├── SPDK NVMe bdev → NVMe namespace
                └── io_uring file (development/validation)
```

In the current deployment, one ChunkServer process hosts one OSD instance. An OSD can host multiple PGs and binds to one configured local storage backend. An OSD is a data-service process/instance, not an NVMe SSD: production deployments typically connect an SPDK NVMe bdev to an NVMe namespace, while development and validation use an io_uring file backend.

The default logical Chunk size is 4 MiB. This is the semantic boundary between OmniChunkStore and its adapters; it is not the physical NVMe block size and does not require every device I/O to be exactly 4 MiB.

Development/validation uses TCP/IP and the SPDK `uring` (io_uring) file backend. High-performance deployments use RDMA for the data plane and SPDK NVMe bdev with real NVMe devices.

## Pool Strategies

A Pool combines two independent dimensions: whether a Chunk can be overwritten and whether data uses replication or erasure coding.

| Strategy | Update semantics | Protection and consistency |
| --- | --- | --- |
| `MUTABLE_R3` | Overwrites and random writes are allowed | Three replicas; Multi-Raft provides update ordering, replication, and commit |
| `IMMUTABLE_R3` | A Sealed Chunk cannot be overwritten; updates create a new version | Three replicas; uses `seal-and-new` and avoids entering Multi-Raft for every update |
| `MUTABLE_EC42` | Overwrites are allowed through versioned COW | 4+2 erasure coding; Multi-Raft orders logical updates and EC protects the data |
| `IMMUTABLE_EC42` | A Sealed Chunk cannot be overwritten; new data uses a new version | 4+2 erasure coding; uses `seal-and-new` without per-update Raft entries for immutable data |

The current implementation focuses on `MUTABLE_R3`, PG/Multi-Raft, and the basic Chunk I/O path. EC and Immutable paths are planned evolution.

## Current Status

| Capability | Status |
| --- | --- |
| Monitor control plane and OSD registration | Available |
| Basic Chunk read, write, and delete | Available |
| PG / Multi-Raft three-replica path | Available |
| Go SDK | Available |
| Docker three-Monitor, three-OSD environment | Available |
| SPDK `uring` local I/O backend | Available |
| Prometheus / OpenTelemetry observability | Evolving |
| Erasure Coding and Immutable Pools | Planned / evolving |
| RDMA, SPDK NVMe, and real-NVMe deployment | Experimental |

## Quick Start

Run from the repository root:

```bash
# Generate protocols and build the project
make build

# Run unit tests
make unit

# Start the development/validation cluster
docker compose -f deploy/docker/compose/runtime.yml up -d \
  omnistore-monitor-1 omnistore-monitor-2 omnistore-monitor-3 \
  omnistore-osd-1 omnistore-osd-2 omnistore-osd-3
```

Stop the development cluster:

```bash
docker compose -f deploy/docker/compose/runtime.yml down
```

### JuiceFS Demo

JuiceFS access backed by OmniChunkStore is currently supported. To quickly
try the filesystem demo, run:

```bash
make juicefs
```

This starts three Monitor nodes, three OSDs, Redis, and a JuiceFS client,
then creates the default pool and filesystem. Enter the `juicefs-client`
container using the command printed by the script and use `/mnt/juicefs` for
file I/O. This is a local demo, not a production deployment; stop it while
keeping its data with:

```bash
docker compose -p omnichunkstore-juicefs-demo \
  -f deploy/docker/compose/runtime.yml \
  -f deploy/docker/compose/juicefs.yml down
```

## Testing

```bash
make unit                  # C++, Monitor, and Go SDK unit tests
make integration-omnistore # OmniChunkStore integration tests
make integration-juicefs   # JuiceFS integration tests
make integration           # Run all integration suites
make performance           # JuiceFS performance tests
make performance-rados     # RADOS comparison tests
```

Integration and performance suites use Docker. A meaningful performance comparison must record the hardware, container topology, PG count, protection policy, and exact command.

## Repository Layout

```text
OmniChunkStore/
├── api/proto/                 # Shared Protobuf source files
│   ├── monitor/               # Public Monitor protocol
│   └── chunkserver/           # Public ChunkServer protocol
├── cmd/
│   ├── monitor/               # Monitor executable entrypoint
│   ├── chunkserver/           # ChunkServer/OSD executable entrypoint
│   └── admin/                 # Administration CLI
├── src/
│   ├── monitor/               # Go control-plane service implementation
│   └── chunkserver/           # C++ data-plane service implementation
│       ├── osd/               # Service startup, RPC dispatch, and Monitor coordination
│       ├── pg/                # PG lifecycle and CPU shard management
│       │   └── mutable/       # Existing Mutable operations, state machine, and Raft replication
│       │       └── raftgroup/ # Raft implementation and its disk log
│       ├── localstore/        # Shared local object storage, blobs, and I/O
│       ├── transport/         # RPC, TCP/RDMA transport, and private protocols
│       ├── runtime/           # SPDK sharding and Reactor runtime
│       ├── monitor_client/    # ChunkServer-to-Monitor client
│       ├── config/            # Configuration parsing and validation
│       ├── log/               # Logging configuration
│       └── observability/     # C++ Metrics and Trace
├── sdk/go/                    # Go Chunk SDK
├── deploy/                   # Deployment manifests, configuration, and images
├── tests/                    # Unit, integration, robustness, and performance tests
├── observability/            # Metrics, Trace, and Profiling tooling configuration
└── docs/                     # Staged architecture diagrams and design material
```

Mutable requests follow `osd → pg/manager → pg/mutable → localstore`. Raft and its log belong to the Mutable implementation. This reorganization preserves existing protocols, persistence formats, and consistency semantics; Immutable Pool is not implemented yet.

## License

OmniChunkStore is licensed under [MulanPSL-2.0](LICENSE). Components adapted from FastBlock retain their original license and copyright notices.
