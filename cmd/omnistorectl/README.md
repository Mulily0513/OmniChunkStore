# omnistorectl

`omnistorectl` 通过 Monitor 管理 OmniStore 集群。使用 `make omnistorectl`
生成 `build/bin/omnistorectl`。

```sh
omnistorectl --config /etc/omnistore/omnistore.json cluster status
omnistorectl --monitor monitor-1:3333,monitor-2:3333 cluster map --watch
omnistorectl cluster set noout
omnistorectl cluster unset noout
omnistorectl pool list
omnistorectl pool create --name data --mode mutable --pg-count 8 --pg-size 3
omnistorectl pool delete --name data
omnistorectl osd list --detail
omnistorectl osd config 1
omnistorectl osd out 1
omnistorectl osd in 1
omnistorectl pg list --output json
omnistorectl pg replicas --pool-id 1
omnistorectl tui
```

查询默认输出表格。脚本可以用 `--output json` 读取 Monitor 返回的字段。
`cluster map`、`osd list` 和 `pg list` 支持 `--watch` 和 `--interval`。
`cluster set` 和 `cluster unset` 支持 `noout` 与 `no-rebalance`。
