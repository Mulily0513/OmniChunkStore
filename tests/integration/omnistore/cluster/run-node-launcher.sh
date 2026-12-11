#!/usr/bin/env bash
# SPDX-License-Identifier: MulanPSL-2.0
# Run in an isolated Linux environment with two free CPU cores and free port 3333.
set -euo pipefail
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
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
    for id in 1 2; do
        if pid="$(pid_of "$id")"; then kill -TERM "$pid" 2>/dev/null || true; fi
    done
    for (( attempt=0; attempt<240; ++attempt )); do
        if [[ ! -e "$lab/osd-1/osd.pid" && ! -e "$lab/osd-2/osd.pid" ]]; then return; fi
        sleep 0.1
    done
    return 1
}

cleanup() {
    stop_osds || true
    if [[ -n "${monitor_pid:-}" ]]; then kill -TERM "$monitor_pid" 2>/dev/null || true; fi
    if [[ -n "${port_pid:-}" ]]; then kill -TERM "$port_pid" 2>/dev/null || true; fi
}
trap cleanup EXIT

read -r core1 core2 < <(python3 - <<'PY'
import os
cores = sorted(cpu for cpu in os.sched_getaffinity(0) if cpu < 128)
if len(cores) < 2:
    raise SystemExit("two ChunkServer-supported cores required")
print(*cores[:2])
PY
)

cat > "$lab/monitor.json" <<EOF_MON
{"monitors":["monitor1"],"mon_host":["127.0.0.1"],"data_dir":"$lab/monitor",
"log_path":"$lab/monitor.log","log_level":"info","election_master_key":"node-launcher-test"}
EOF_MON
"$bin/monitor" -conf="$lab/monitor.json" -id=monitor1 -max-core=1 >"$lab/monitor.stdout" 2>&1 &
monitor_pid=$!
ctl() { "$bin/omnistorectl" -m 127.0.0.1 "$@"; }

for id in 1 2; do
    directory="$lab/osd-$id"
    mkdir "$directory"
    truncate -s 8G "$directory/device.img"
    printf '%s\n' "$directory/device.img" >"$directory/disk"
    cat >"$lab/osd-$id.json" <<EOF_OSD
{"transport":"tcp","osd_address":"127.0.0.1","mon_host":["127.0.0.1"],
"osd_local_dir":"$directory","bdev_type":"aio","metrics_port":$((19200 + id)),
"osd_no_huge":true,"osd_mem_size_mb":2048,"osd_host":"one-node"}
EOF_OSD
    core="$core1"
    if [[ "$id" == 2 ]]; then core="$core2"; fi
    OMNISTORE_CORE_ID="$core" timeout 35 "$osd" -C "$lab/osd-$id.json" --mkfs -S 1         >"$directory/mkfs.log" 2>&1
done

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
"$osd" -C "$lab/node.json" | tee "$lab/launch.log"
p1="$(pid_of 1)"
p2="$(pid_of 2)"
[[ "$p1" != "$p2" ]]
kill -0 "$p1" "$p2"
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

ctl pool create --name node-io --pg-count 1 --pg-size 2 --failure-domain osd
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
run_io() {
    (cd "$repo/tests/integration/omnistore/sdk/go"
     OMNISTORE_NODE_TEST_PHASE="$1" go test -tags integration -run '^TestNodeLauncherPersistence$' -count=1 -v)
}
wait_for_active() {
    for (( attempt=0; attempt<100; ++attempt )); do
        if ctl -o json pg list >"$lab/pg-map.json" 2>/dev/null &&
           python3 -c 'import json,sys; sys.exit(json.load(sys.stdin)["pgs"]["1"]["pi"][0]["state"] != 2)' <"$lab/pg-map.json"; then
            return
        fi
        sleep 0.5
    done
    return 1
}
wait_for_active
run_io write
stop_osds
"$osd" -C "$lab/node.json" | tee "$lab/restart.log"
[[ "$(pid_of 1)" != "$p1" && "$(pid_of 2)" != "$p2" ]]
[[ "$(cat "$lab/osd-1/rpc_port_0")" == "$port1" && "$(cat "$lab/osd-2/rpc_port_0")" == "$port2" ]]
wait_for_active
run_io read
stop_osds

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
