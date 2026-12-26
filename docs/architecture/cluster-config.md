# Cluster configuration

`omnistorectl config` sends configuration operations through the current Monitor
leader. Monitor validates explicit overrides and writes each batch in a single
embedded etcd transaction. ChunkServer uses the existing asynchronous Monitor
client and never accesses etcd.

## ChunkServer module boundaries

```text
src/chunkserver/
├── osd.cc / osd.h
├── chunkserver_metrics.cc / chunkserver_metrics.h
├── service/
├── pg/
├── localstore/
├── transport/
└── runtime/
    ├── config/
    ├── memory/
    └── observability/
```

OSD owns startup and component wiring. Service owns Monitor exchange and RPC
dispatch, PG owns replication and recovery, LocalStore owns the device and
object IO, and Transport owns network resources. Runtime also retains the
existing core, Shard and poller helpers. The metrics aggregator at the
composition boundary combines module collectors through one exporter.

The Monitor gRPC `Handle` envelope carries `ConfigRequest` and
`ConfigResponse` at field 25. Apply mutates desired state in one transaction,
Dump returns explicit overrides, Snapshot resolves an instance, Report records
a daemon observation, and Status queries observations. The data-plane RPCs
and existing OSD boot metadata keep their existing fields.

## Desired and reported configuration

- `/config/settings/<scope>/<key>` holds explicit overrides.
- `/config/settings/_revision` is touched in the same transaction. The marker's
  etcd modification revision identifies the desired snapshot, including after
  removal of the last override.
- `/config/status/<instance>` holds the latest report with a server timestamp.
  A report may be stale if the daemon is disconnected. Its received and applied
  revisions describe that report, not the current state of a disconnected daemon.

Scopes are `global`, `monitor`, `monitor.<id>`, `osd`, and `osd.<id>`.
An instance takes its explicit setting first, then the daemon-type override,
then the global override, then the schema default.

## Commands

```sh
omnistorectl -m monitor:3333 config set osd slow_io_warn_us 85000
omnistorectl -m monitor:3333 config get osd slow_io_warn_us
omnistorectl -m monitor:3333 config apply --config settings.yaml
omnistorectl -m monitor:3333 config dump
omnistorectl -m monitor:3333 config show osd.1
omnistorectl -m monitor:3333 config status
omnistorectl -m monitor:3333 config unset osd slow_io_warn_us
```

```yaml
monitor:
  log_level: warn
osd:
  slow_io_warn_us: "85000"
```

JSON uses the same shape. Apply writes only explicitly supplied keys and
rejects duplicate keys or null values. The input file can also be selected with
`OMNISTORE_SETTINGS_FILE`. The apply command's `--config` overrides that
environment variable. For setting values, repeated `--set scope/key=value`
flags override the YAML or JSON object in `OMNISTORE_SETTINGS`, which in turn
overrides the settings file. Omitted keys are left untouched. Effective
defaults come from the schema when a daemon resolves its configuration. Set, unset, get and apply are configuration operations;
the root command's `--monitor` still selects the RPC endpoint.

## Daemon behavior

Local bootstrap still supplies Monitor identity, etcd addresses and disk state,
or OSD identity inputs, Monitor endpoints, local device and SPDK startup
parameters. Mkfs uses that local information. Normal OSD startup initializes
SPDK and LocalStore, registers the durable UUID, then obtains and validates the
cluster snapshot before PG startup and data listeners. ControlPlane refreshes
configuration on the existing synchronization cadence. Failed reads leave the
most recently applied values in place.

Monitor applies `log_level` using Zap's atomic threshold before election and
refreshes it on every Monitor. OSD applies `slow_io_warn_us` to the existing
LocalStore diagnostics. All Shards read a single atomically published value.
OSD reads `msg_tcp_max_in_flight` from the initial snapshot before constructing
its connection cache. A running OSD reports changes to that value as pending
restart until the next launch applies the new limit. SPDK `log_level` stays
in local bootstrap because SPDK consumes it before the first Monitor snapshot
and its non-atomic threshold cannot safely be changed while Reactors are active.

`immutable_repair_interval_ms` is also local OSD startup configuration. It
sets the minimum interval between new quorum-replica or EC repair probes per
Shard (default 100 ms, range 10–10000 ms). Each Shard still has at most one
job in flight; with N Shards the configured start-rate ceiling is roughly
N × 1000 / interval per second. This is a job start budget, not a byte cap.
Zero is rejected so an OSD cannot silently disable durable repair.

The JSON definitions are embedded in Go and included in the C++ build for
typed OSD validation. Runtime provides parsing and generic validation. Monitor
owns desired persistence and scope resolution, Service handles synchronization,
and LocalStore owns slow IO semantics.


## Verification

The manual Node Launcher integration covers loading before Ready, online
threshold changes, invalid-value rejection, Monitor restart and reconnect,
pending restart and application after OSD restart, and persistence readback.
Set `OMNISTORE_NODE_TEST_SHARDS=2` for two Shards per OSD.

The manual `tests/integration/omnistore/cluster/config-monitor-failover.sh`
harness runs three Monitors, checks atomic batch rejection and validates
recovery of the desired snapshot after the leader stops. Build Monitor and
omnistorectl first. The updated default CI still runs protocol, unit and
JuiceFS FUSE/S3 regressions. Additional test lanes remain manual.
