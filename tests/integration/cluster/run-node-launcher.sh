#!/usr/bin/env bash
# SPDX-License-Identifier: MulanPSL-2.0
# Run in an isolated Linux environment with two free CPU cores and free port 3333.
set -euo pipefail
scenario=${1:-healthy}
case "$scenario" in
    healthy|fault) ;;
    *) echo "usage: $0 [healthy|fault]" >&2; exit 2 ;;
esac
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
bin="${OMNISTORE_TEST_BIN_DIR:-$repo/build/bin}"
osd="${OMNISTORE_TEST_OSD:-$bin/chunkserver}"
lab="$(mktemp -d "${TMPDIR:-/tmp}/omnistore-node.XXXXXX")"
printf 'node launcher logs: %s\n' "$lab"
export OMNISTORE_CORE_LOCK_DIR="$lab/core-locks"

pid_of() {
    [[ -r "$lab/osd-$1/osd.pid" ]] || return 1
    cat "$lab/osd-$1/osd.pid"
}

stop_osds() {
    local id pid
    for id in 1 2 3; do
        if pid="$(pid_of "$id")"; then kill -TERM "$pid" 2>/dev/null || true; fi
    done
    for (( attempt=0; attempt<240; ++attempt )); do
        if [[ ! -e "$lab/osd-1/osd.pid" && ! -e "$lab/osd-2/osd.pid" && ! -e "$lab/osd-3/osd.pid" ]]; then return; fi
        sleep 0.1
    done
    return 1
}

cleanup() {
    if [[ -n "${paused_osd:-}" ]]; then kill -CONT "$paused_osd" 2>/dev/null || true; fi
    if [[ -n "${management_proxy_pid:-}" ]]; then kill -TERM "$management_proxy_pid" 2>/dev/null || true; fi
    stop_osds || true
    if [[ -n "${monitor_pid:-}" ]]; then kill -TERM "$monitor_pid" 2>/dev/null || true; fi
    if [[ -n "${port_pid:-}" ]]; then kill -TERM "$port_pid" 2>/dev/null || true; fi
}
trap cleanup EXIT

source "$repo/tests/infrastructure/common/integration-topology.sh"
shards_per_osd=$integration_shards
membership=${OMNISTORE_NODE_TEST_MEMBERSHIP:-0}
if [[ "$scenario" == healthy && ( "$membership" != 0 || "${OMNISTORE_NODE_TEST_STALL_SHARD:-0}" != 0 ) ]]; then
    echo 'Membership recovery and stalled reactors belong to Robustness' >&2
    exit 2
fi
read -r core1 core2 learner_cores < <(python3 - "$shards_per_osd" "$membership" <<'PY'
import os
import sys
count = int(sys.argv[1])
membership = int(sys.argv[2])
cores = sorted(cpu for cpu in os.sched_getaffinity(0) if cpu < 128)
if count < 1 or len(cores) < (2 + membership) * count or (membership and count < 2):
    raise SystemExit("insufficient ChunkServer-supported cores")
print(*(",".join(map(str, cores[index * count:(index + 1) * count])) for index in range(2 + membership)))
PY
)

cat > "$lab/monitor.json" <<EOF_MON
{"monitors":["monitor1"],"mon_host":["127.0.0.1"],"data_dir":"$lab/monitor",
"log_path":"$lab/monitor.log","log_level":"info","election_master_key":"node-launcher-test"}
EOF_MON
start_monitor() {
    "$bin/monitor" -conf="$lab/monitor.json" -id=monitor1 -max-core=1 >>"$lab/monitor.stdout" 2>&1 &
    monitor_pid=$!
}
start_monitor
ctl() { "$bin/omnistorectl" -m 127.0.0.1 "$@"; }

run_io() {
    (cd "$repo/tests/integration/sdk/go"
     OMNISTORE_NODE_TEST_PHASE="$1" OMNISTORE_NODE_TEST_POOL="${2:-1}" \
        go test -tags integration -run '^TestNodeLauncherPersistence$' -count=1 -v)
}
wait_for_active() {
    for (( attempt=0; attempt<100; ++attempt )); do
        if ctl -o json pg list >"$lab/pg-map.json" 2>/dev/null &&
           python3 -c 'import json,sys; sys.exit(any(pg["state"] != 2 for pg in json.load(sys.stdin)["pgs"]["1"]["pi"]))' <"$lab/pg-map.json"; then
            return
        fi
        sleep 0.5
    done
    return 1
}

wait_config() {
    local threshold="$1" revision="$2"
    for (( attempt=0; attempt<40; ++attempt )); do
        if ctl config status >"$lab/config-status.json" 2>/dev/null &&
            jq -e --arg value "$threshold" --argjson revision "$revision" '
                [.[] | select(.instance | startswith("osd."))] |
                length == 2 and all(
                    (.received_revision // 0) == $revision and
                    (.applied_revision // 0) == $revision and
                    .effective.slow_io_warn_us == $value and
                    (.restart_required // []) == [] and (.error // "") == ""
                )
            ' "$lab/config-status.json" >/dev/null; then
            return
        fi
        sleep 0.5
    done
    cat "$lab/config-status.json" >&2
    return 1
}

set_threshold() {
    local threshold="$1"
    ctl config set osd slow_io_warn_us "$threshold" | jq -er .revision
}

start_management_proxy() {
    rm -f "$lab/management-proxy-ready"
    python3 - "$lab/management-proxy-ready" <<'PY' &
from pathlib import Path
from select import select
from socket import create_connection
from socketserver import BaseRequestHandler, ThreadingTCPServer
import sys

class ManagementRelay(BaseRequestHandler):
    def handle(self):
        try:
            with create_connection(("127.0.0.1", 19303), timeout=2) as upstream:
                sockets = {self.request: upstream, upstream: self.request}
                while True:
                    for source in select(list(sockets), [], [])[0]:
                        data = source.recv(65536)
                        if not data:
                            return
                        sockets[source].sendall(data)
        except OSError:
            return

class ManagementListener(ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

with ManagementListener(("127.0.0.1", 19403), ManagementRelay) as server:
    Path(sys.argv[1]).touch()
    server.serve_forever()
PY
    management_proxy_pid=$!
    for (( attempt=0; attempt<40; ++attempt )); do
        [[ ! -e "$lab/management-proxy-ready" ]] || return 0
        kill -0 "$management_proxy_pid" || return 1
        sleep 0.05
    done
    return 1
}

prepare_osd() {
    local id="$1" core="$2" host="$3" uuid directory="$lab/osd-$1"
    mkdir "$directory"
    truncate -s 8G "$directory/device.img"
    printf '%s\n' "$directory/device.img" >"$directory/disk"
    cat >"$lab/osd-$id.json" <<EOF_OSD
{"transport":"tcp","osd_address":"127.0.0.1",
"osd_local_dir":"$directory","bdev_type":"uring","metrics_port":$((19200 + id)),
"osd_no_huge":true,"osd_mem_size_mb":2048,"osd_host":"$host",
"osd_management_address":"127.0.0.1:$((19300 + id))"}
EOF_OSD
    uuid=$(cat /proc/sys/kernel/random/uuid)
    OMNISTORE_NODE_CORES="$core" timeout 35 "$osd" -C "$lab/osd-$id.json" --mkfs \
        -U "$uuid" -S "$shards_per_osd" >"$directory/mkfs.log" 2>&1
    [[ $(<"$directory/osd_uuid") == "$uuid" ]]
    local management_port=$((19300 + id))
    if [[ "$id" == 3 ]]; then management_port=19403; fi
    ctl osd register "$uuid" "127.0.0.1:$management_port"
}
prepare_osd 1 "$core1" one-node
prepare_osd 2 "$core2" one-node

cat >"$lab/node.json" <<EOF_NODE
{"startup_timeout_sec":40,"local_osds":[{"config":"osd-1.json","cpus":[$core1]},
{"config":"osd-2.json","cpus":[$core2]}]}
EOF_NODE
sed "s/\[$core2\]/[$core1]/" "$lab/node.json" >"$lab/duplicate.json"
if "$osd" -C "$lab/duplicate.json" >"$lab/duplicate-cpu.log" 2>&1; then exit 1; fi
grep -q 'repeated' "$lab/duplicate-cpu.log"
# A different filename for the same inode must still be rejected.
cp "$lab/osd-2/disk" "$lab/osd-2/disk.original"
ln "$lab/osd-1/device.img" "$lab/osd-2/device-alias.img"
{ printf '%s\n' "$lab/osd-2/device-alias.img"; tail -n +2 "$lab/osd-2/disk.original"; } >"$lab/osd-2/disk"
if "$osd" -C "$lab/node.json" >"$lab/duplicate-device.log" 2>&1; then exit 1; fi
grep -q 'duplicate or invalid OSD device' "$lab/duplicate-device.log"
mv "$lab/osd-2/disk.original" "$lab/osd-2/disk"
if "$osd" -C "$lab/node.json" --mkfs >"$lab/reject-mkfs.log" 2>&1; then exit 1; fi
grep -q 'format each OSD explicitly' "$lab/reject-mkfs.log"
initial_revision="$(set_threshold 45000)"

"$osd" -C "$lab/node.json" | tee "$lab/launch.log"
p1="$(pid_of 1)"
p2="$(pid_of 2)"
[[ "$p1" != "$p2" ]]
kill -0 "$p1" "$p2"
for (( shard=0; shard<shards_per_osd; ++shard )); do
    test -s "$lab/osd-1/rpc_port_$shard"
    test -s "$lab/osd-2/rpc_port_$shard"
done
port1="$(cat "$lab/osd-1/rpc_port_0")"
port2="$(cat "$lab/osd-2/rpc_port_0")"
[[ "$port1" != "$port2" ]]
grep -q "spdk_pid$p1" "$lab/osd-1/launcher.log"
grep -q "spdk_pid$p2" "$lab/osd-2/launcher.log"
grep -q -- "-l $core1 " "$lab/osd-1/launcher.log"
grep -q -- "-l $core2 " "$lab/osd-2/launcher.log"

if "$osd" -C "$lab/node.json" >"$lab/duplicate-start.log" 2>&1; then exit 1; fi
[[ "$(pid_of 1)" == "$p1" && "$(pid_of 2)" == "$p2" ]]
kill -0 "$p1" "$p2"

(cd "$repo/src/monitor" && OMNISTORE_OSD_MANAGEMENT_ENDPOINT=127.0.0.1:19301 \
    go test -count=1 -run '^TestLiveOSDManagementInventory$' -v ./service)

wait_config 45000 "$initial_revision"
if [[ "${OMNISTORE_NODE_TEST_STALL_SHARD:-0}" == 1 ]]; then
    [[ "$shards_per_osd" == 2 ]]
    (cd "$repo/src/monitor" && OMNISTORE_OSD_STALLED_SHARD_ENDPOINT=127.0.0.1:19301 \
        python3 "$repo/tests/robustness/fault/with-stalled-reactor.py" "$p1" "${core1#*,}" \
        go test -count=1 -run '^TestLiveStalledShard$' -v ./service)
    (cd "$repo/src/monitor" && OMNISTORE_OSD_MANAGEMENT_ENDPOINT=127.0.0.1:19301 \
        go test -count=1 -run '^TestLiveOSDManagementInventory$' -v ./service)
    [[ "$(pid_of 1)" == "$p1" ]]
    echo NODE_STALLED_SHARD_PASS
fi
live_revision="$(set_threshold 85000)"
wait_config 85000 "$live_revision"
if ctl config set osd slow_io_warn_us 0 >"$lab/config-invalid.log" 2>&1; then
    echo "invalid slow IO threshold was accepted" >&2
    exit 1
fi
wait_config 85000 "$live_revision"

pending_revision="$(ctl config set osd msg_tcp_max_in_flight 96 | jq -er .revision)"
for (( attempt=0; attempt<40; ++attempt )); do
    if ctl config status | jq -e --argjson revision "$pending_revision" --argjson old "$live_revision" '
        [.[] | select(.instance | startswith("osd."))] |
        length == 2 and all(
            .received_revision == $revision and .applied_revision == $old and
            .effective.msg_tcp_max_in_flight == "64" and .restart_required == ["msg_tcp_max_in_flight"]
        )
    ' >/dev/null; then
        break
    fi
    sleep 0.5
done
(( attempt < 40 ))
restored_revision="$(ctl config unset osd msg_tcp_max_in_flight | jq -er .revision)"
wait_config 85000 "$restored_revision"

if [[ "$scenario" == fault ]]; then
    kill -TERM "$monitor_pid"
    wait "$monitor_pid"
    monitor_pid=""
    sleep 4
    kill -0 "$p1" "$p2"
    start_monitor
    for (( attempt=0; attempt<30; ++attempt )); do
        if ctl --timeout 1s config dump >"$lab/config-restored.json" 2>/dev/null; then
            break
        fi
        sleep 0.5
    done
    jq -e --argjson rev "$restored_revision" '
        .revision == $rev and .values["osd/slow_io_warn_us"] == "85000"
    ' "$lab/config-restored.json" >/dev/null
    reconnect_revision="$(set_threshold 55000)"
    wait_config 55000 "$reconnect_revision"
    [[ "$(pid_of 1)" == "$p1" && "$(pid_of 2)" == "$p2" ]]
    echo CONFIG_MONITOR_RESTART_PASS
fi

ctl pool create --name node-io --pg-count "$shards_per_osd" --pg-size 2 --failure-domain osd
# The Monitor can lower effective replica count when there are too few hosts.
ctl pool create --name distinct-hosts --pg-count 1 --pg-size 2 --failure-domain host
ctl -o json pg list >"$lab/failure-domain.json"
python3 - "$lab/failure-domain.json" <<'PYTHON'
import json
import sys
with open(sys.argv[1]) as file:
    pgs = json.load(file)["pgs"]
assert len(pgs["1"]["pi"][0]["osdid"]) == 2, pgs
assert len(pgs["2"]["pi"][0]["osdid"]) == 1, pgs
PYTHON

wait_for_active
run_io write
(cd "$repo/src/monitor" && OMNISTORE_OSD_IO_ENDPOINTS=127.0.0.1:19301,127.0.0.1:19302 \
    go test -count=1 -run '^TestLiveOSDManagementCumulativeIO$' -v ./service)
stop_osds
set_threshold 75000 >/dev/null
restart_revision="$(ctl config set osd msg_tcp_max_in_flight 96 | jq -er .revision)"
"$osd" -C "$lab/node.json" | tee "$lab/restart.log"
[[ "$(pid_of 1)" != "$p1" && "$(pid_of 2)" != "$p2" ]]
[[ "$(cat "$lab/osd-1/rpc_port_0")" == "$port1" && "$(cat "$lab/osd-2/rpc_port_0")" == "$port2" ]]
wait_config 75000 "$restart_revision"
jq -e '[.[] | select(.instance | startswith("osd."))] | all(.effective.msg_tcp_max_in_flight == "96")' "$lab/config-status.json" >/dev/null
wait_for_active
run_io read
if [[ "$shards_per_osd" == 2 ]]; then
    ctl -o json pg list >"$lab/pg-map.json"
    ctl -o json osd list >"$lab/osd-map.json"
    for pg in 0 1; do
        placement=$(jq -cer --argjson pg "$pg" '
            .pgs["1"].pi[] | select((.pgid // 0) == $pg) | [.coreindex // 0, .osdid]
        ' "$lab/pg-map.json")
        endpoints=$(jq -er --argjson placement "$placement" '
            def tcp_endpoint($shard):
                .sharded_ports[$shard | tostring].endpoints[] |
                select(.transport == 1) | "\(.address):\(.port)";
            [ .osds[] | select(.osdid as $id | $placement[1] | index($id)) |
                [tcp_endpoint($placement[0]), tcp_endpoint(1-$placement[0])] |
                select(length == 2) | join(",") ] | select(length == 2) | join(" ")
        ' "$lab/osd-map.json")
        (cd "$repo/sdk/go" && OMNISTORE_TEST_PG="$pg" \
            OMNISTORE_TEST_SHARD_PAIRS="$endpoints" \
            go test -tags integration -run '^TestLiveShardEndpointDoesNotForward$' -count=1 -v ./internal/transport/datatcp)
    done
fi
if [[ "$scenario" == fault && "$shards_per_osd" == 2 ]]; then
    if ! (cd "$repo/sdk/go" && OMNISTORE_TEST_STALE_ROUTE_MONITOR=127.0.0.1:3333 \
        go test -tags integration -run '^TestLiveMutableStaleShardRefresh$' -count=1 -v .); then
        printf 'Stale-route fixture PG placement before probe:\n' >&2
        cat "$lab/pg-map.json" >&2
        printf 'Stale-route fixture PG placement after failure:\n' >&2
        ctl -o json pg list >&2 || true
        exit 1
    fi
fi
if [[ "$membership" == 1 ]]; then
    ctl pool create --name expand --pg-count "$shards_per_osd" --pg-size 3 --failure-domain osd
    run_io write 3
    start_management_proxy
    prepare_osd 3 "$learner_cores" second-node
    cat >"$lab/learner-node.json" <<EOF_NODE
{"startup_timeout_sec":40,"local_osds":[{"config":"osd-3.json","cpus":[$learner_cores]}]}
EOF_NODE
    paused_osd="$(pid_of 2)"
    kill -STOP "$paused_osd"
    "$osd" -C "$lab/learner-node.json" | tee "$lab/learner-launch.log"
    learner_port="$(cat "$lab/osd-3/rpc_port_1")"
    find_learner() {
        ctl --timeout 1s -o json osd list | jq -er --argjson port "$learner_port" '
            .osds[] | select(.isup and .sharded_ports["1"].port == $port) | .osdid
        '
    }
    pending_membership() {
        ctl --timeout 1s -o json pg list | jq -ce --argjson learner "$learner_id" '
            .pgs["3"].pi[] | select(.coreindex == 1 and (.osdid | length == 2) and
                (.newosdid // [] | length == 3 and index($learner) != null) and
                (.confirmed_membership_index // 0) == 0) |
            {coreindex, osdid, newcoreindex, newosdid}
        '
    }
    for (( attempt=0; attempt<20; ++attempt )); do
        if learner_id="$(find_learner)" && pending_membership >"$lab/membership-pending.json"; then break; fi
        sleep 0.25
    done
    test -s "$lab/membership-pending.json"
    kill -TERM "$monitor_pid"
    wait "$monitor_pid"
    monitor_pid=""
    start_monitor
    for (( attempt=0; attempt<30; ++attempt )); do
        if pending_membership >"$lab/membership-restored.json" 2>/dev/null; then break; fi
        sleep 0.5
    done
    cmp "$lab/membership-pending.json" "$lab/membership-restored.json"
    dead_osd="$paused_osd"
    kill -KILL "$dead_osd"
    paused_osd=""
    for (( attempt=0; attempt<40; ++attempt )); do
        if ! kill -0 "$dead_osd" 2>/dev/null; then break; fi
        sleep 0.1
    done
    ! kill -0 "$dead_osd" 2>/dev/null
    cat >"$lab/membership-restart-node.json" <<EOF_NODE
{"startup_timeout_sec":40,"local_osds":[{"config":"osd-2.json","cpus":[$core2]}]}
EOF_NODE
    "$osd" -C "$lab/membership-restart-node.json" | tee "$lab/membership-restart.log"
    [[ "$(pid_of 2)" != "$dead_osd" ]]
    for (( attempt=0; attempt<100; ++attempt )); do
        if ctl -o json pg list >"$lab/membership-map.json" && jq -e --argjson learner "$learner_id" '
            [.pgs["3"].pi[] | select(.coreindex == 1)] | length > 0 and all(
                .state == 2 and (.osdid | length == 3 and index($learner) != null) and
                .confirmed_membership_index > 0 and (.newosdid // [] | length == 0)
            )
        ' "$lab/membership-map.json" >/dev/null; then
            break
        fi
        sleep 0.5
    done
    if (( attempt == 100 )); then
        echo "Monitor did not confirm the new member on Shard 1" >&2
        ctl -o json osd list >&2
        ctl -o json pg list >&2
        exit 1
    fi
    run_io read 3
    echo NODE_MEMBERSHIP_RESTART_PASS
    echo NODE_MEMBERSHIP_TEST_PASS
    ctl pool create --name immutable-observed --mode immutable --pg-count 2 --pg-size 3 --failure-domain osd
    (cd "$repo/src/monitor" && OMNISTORE_IMMUTABLE_TEST_POOL=4 \
        OMNISTORE_IMMUTABLE_OBSERVATION_ENDPOINTS=127.0.0.1:19301,127.0.0.1:19302,127.0.0.1:19303 \
        go test -count=1 -run '^TestLiveImmutablePGObservations$' -v ./service)
    (cd "$repo/sdk/go" && OMNISTORE_IMMUTABLE_TEST_POOL=4 OMNISTORE_IMMUTABLE_TEST_MONITOR=127.0.0.1:3333 \
        OMNISTORE_IMMUTABLE_TEST_CROSS_PG=1 OMNISTORE_IMMUTABLE_TEST_TRANSPORT=tcp \
        go test -tags integration -count=1 -run '^TestLiveHeavyweightPublicAPI$' -v .)

    wait_learner_health() {
        local expected_up="$1" output="$2" attempt
        for (( attempt=0; attempt<40; ++attempt )); do
            if ctl --timeout 1s -o json osd list >"$output" &&
                jq -e --argjson id "$learner_id" --argjson up "$expected_up" '
                    (.osds | length == 3) and all(.osds[];
                        .isin and ((.isup // false) == (if .osdid == $id then $up else true end)))
                ' "$output" >/dev/null; then return 0; fi
            sleep 0.5
        done
        cat "$output" >&2
        return 1
    }
    partitioned_pid="$(pid_of 3)"
    kill -TERM "$management_proxy_pid"
    wait "$management_proxy_pid" || test "$?" -eq 143
    management_proxy_pid=""
    wait_learner_health false "$lab/management-partition.json"
    partition_revision="$(set_threshold 46000)"
    run_io read 3
    start_management_proxy
    wait_learner_health true "$lab/management-rejoined.json"
    [[ "$(pid_of 3)" == "$partitioned_pid" && "$(cat "$lab/osd-3/rpc_port_1")" == "$learner_port" ]]
    (cd "$repo/src/monitor" && OMNISTORE_OSD_MANAGEMENT_ENDPOINT=127.0.0.1:19303 \
        OMNISTORE_OSD_CONFIG_REVISION="$partition_revision" go test -count=1 -run '^TestLiveOSDManagementInventory$' -v ./service)
    run_io read 3
    echo NODE_MANAGEMENT_PARTITION_PASS
fi
stop_osds

if [[ "$scenario" == healthy ]]; then
    echo NODE_LAUNCHER_TEST_PASS
    exit 0
fi

# One child cannot start its required Metrics listener. Roll back the other child.
python3 - "$lab/port-ready" <<'PY' &
import socket
import sys
import time
with socket.socket() as sock:
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("0.0.0.0", 19202))
    sock.listen()
    with open(sys.argv[1], "w"):
        pass
    time.sleep(90)
PY
port_pid=$!
for (( attempt=0; attempt<100; ++attempt )); do
    [[ ! -e "$lab/port-ready" ]] || break
    sleep 0.05
done
[[ -e "$lab/port-ready" ]]
if "$osd" -C "$lab/node.json" >"$lab/rollback.log" 2>&1; then exit 1; fi
grep -q 'stopping OSDs started by this invocation' "$lab/rollback.log"
grep -q 'start required Metrics listener' "$lab/osd-2/launcher.log"
[[ ! -e "$lab/osd-1/osd.pid" && ! -e "$lab/osd-2/osd.pid" ]]
echo NODE_LAUNCHER_TEST_PASS
