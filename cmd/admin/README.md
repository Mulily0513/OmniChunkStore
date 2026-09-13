# admin

`admin` 是 OmniStore 的 Monitor 管理命令行工具。默认从
`/etc/omnistore/omnistore.json` 读取 Monitor 地址，也可以直接通过
`--monitor` 指定一个或多个 `host[:port]`。

```bash
# 查看集群状态
admin cluster status

# 查看 OSD、Pool 和 PG
admin osd list
admin pool list
admin pg list

# 创建和删除 Pool
admin pool create --name data --pg-count 8 --pg-size 3
admin pool delete --name data

# 打开交互式集群面板，按 r 刷新、按 q 退出
admin tui
```

临时指定 Monitor 时不需要配置文件：

```bash
admin --monitor monitor-1:3333 --monitor monitor-2:3333 cluster status
```

已有部署脚本使用的 `-op=...` 入口仍然保留；新命令和 TUI 使用同一个
Monitor gRPC 协议和端点故障转移逻辑。
