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
