#!/usr/bin/env bash
set -euo pipefail

repo=$(cd "$(dirname "$0")/../../.." && pwd)
bin=${OMNISTORE_PERF_BIN:-$repo/build/bin}
osd=${OMNISTORE_PERF_OSD:-$bin/chunkserver}
lab=$(mktemp -d "${TMPDIR:-/tmp}/immutable-perf.XXXXXX")
printf 'Immutable lab: %s\n' "$lab"
ulimit -c 0
export OMNISTORE_CORE_LOCK_DIR="$lab/core-locks"
export OMNISTORE_E2E_MONITORS=127.0.0.1:3333 OMNISTORE_E2E_DATA_TRANSPORT=tcp
export OMNISTORE_IMMUTABLE_PERF=1

read -r -a cores <<<"$(python3 - <<'PY'
import os
cores = sorted(cpu for cpu in os.sched_getaffinity(0) if cpu < 128)
if len(cores) < 3:
    raise SystemExit('three supported CPUs required')
print(*cores[:3])
PY
)"
[[ ${#cores[@]} == 3 ]]
python3 - <<'PY'
import socket
sockets = []
for port in (2379, 2380, 3333, 19301, 19302, 19303, 19201, 19202, 19203):
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(('127.0.0.1', port))
    sock.listen()
    sockets.append(sock)
PY

monitor_pid=
osd_pids=()
stop_osds() {
    local signal=$1 pid
    for pid in "${osd_pids[@]}"; do kill -"$signal" "$pid" 2>/dev/null || true; done
    for pid in "${osd_pids[@]}"; do wait "$pid" 2>/dev/null || true; done
    osd_pids=()
}
cleanup() {
    stop_osds TERM
    if [[ -n "$monitor_pid" ]]; then
        kill -TERM "$monitor_pid" 2>/dev/null || true
        wait "$monitor_pid" 2>/dev/null || true
    fi
}
trap cleanup EXIT

cat >"$lab/monitor.json" <<EOF
{"monitors":["monitor1"],"mon_host":["127.0.0.1"],"data_dir":"$lab/monitor",
"log_path":"$lab/monitor.log","log_level":"info","election_master_key":"isolated-immutable-perf"}
EOF
"$bin/monitor" -conf="$lab/monitor.json" -id=monitor1 -max-core=1 >"$lab/monitor.stdout" 2>&1 &
monitor_pid=$!
ctl() { "$bin/omnistorectl" -m 127.0.0.1 "$@"; }
wait_until() {
    for (( attempt=0; attempt<120; ++attempt )); do
        if "$@"; then return; fi
        sleep .5
    done
    printf 'Timed out: %s\n' "$*" >&2
    return 1
}
wait_until ctl --timeout 1s config dump >/dev/null 2>"$lab/monitor-wait.log"

for id in 1 2 3; do
    directory="$lab/osd-$id"
    mkdir "$directory"
    truncate -s 8G "$directory/device.img"
    printf '%s\n' "$directory/device.img" >"$directory/disk"
    cat >"$lab/osd-$id.json" <<EOF
{"transport":"tcp","osd_address":"127.0.0.1","osd_local_dir":"$directory",
"bdev_type":"uring","metrics_address":"127.0.0.1","metrics_port":$((19200 + id)),
"osd_no_huge":true,"osd_mem_size_mb":2048,"osd_host":"immutable-perf-$id",
"osd_iobuf_small_pool_count":2048,"osd_iobuf_large_pool_count":256,
"osd_management_address":"127.0.0.1:$((19300 + id))"}
EOF
    uuid=$(cat /proc/sys/kernel/random/uuid)
    OMNISTORE_NODE_CORES="${cores[id-1]}" timeout 60 "$osd" -C "$lab/osd-$id.json" --mkfs \
        -U "$uuid" -S 1 >"$directory/mkfs.log" 2>&1
    ctl osd register "$uuid" "127.0.0.1:$((19300 + id))"
done

osds_booted() {
    local phase=$1 id
    for id in 1 2 3; do
        kill -0 "${osd_pids[id-1]}" 2>/dev/null || return 1
        grep -q 'is booted' "$lab/osd-$id/$phase.log" || return 1
    done
}
start_osds() {
    local phase=$1 id
    for id in 1 2 3; do
        OMNISTORE_NODE_CORES="${cores[id-1]}" "$osd" -C "$lab/osd-$id.json" >"$lab/osd-$id/$phase.log" 2>&1 &
        osd_pids+=("$!")
    done
    wait_until osds_booted "$phase"
}
osds_up() {
    ctl --timeout 2s -o json osd list | jq -e '.osds | length == 3 and all(.isin and .isup)' >/dev/null
}
start_osds initial
wait_until osds_up
ctl pool create --name reserve-first-pool --pg-count 1 --pg-size 3 --failure-domain osd
ctl pool create --name immutable-performance --mode immutable --pg-count 2 --pg-size 3 --failure-domain osd
pgs_ready() {
    ctl --timeout 2s -o json pg list | jq -e '
      .pools["2"] == "immutable-performance" and
      (.pgs["2"].pi | length == 2 and all(.mode == 1 and .state == 2 and (.osdid | unique | length) == 3))
    ' >/dev/null
}
wait_until pgs_ready

capture() {
    local label=$1 id
    for id in 1 2 3; do
        curl -fsS "http://127.0.0.1:$((19200+id))/metrics" >"$lab/metrics-$label-$id.txt"
        cat "/proc/${osd_pids[id-1]}/stat" >"$lab/proc-$label-$id.txt"
    done
}
cd "$repo/tests/integration/omnistore/sdk/go"
if [[ ${OMNISTORE_PERF_SKIP_MATRIX:-0} != 1 ]]; then
    OMNISTORE_IMMUTABLE_PERF_OSD_PIDS=$(IFS=,; echo "${osd_pids[*]}")
    OMNISTORE_IMMUTABLE_PERF_CLK_TCK=$(getconf CLK_TCK)
    export OMNISTORE_IMMUTABLE_PERF_OSD_PIDS OMNISTORE_IMMUTABLE_PERF_CLK_TCK
    capture before
    go test -timeout "${OMNISTORE_IMMUTABLE_PERF_TIMEOUT:-85m}" -count=1 -tags integration \
        -run "${OMNISTORE_IMMUTABLE_PERF_RUN:-^TestImmutablePerformanceMatrix$}" -v | tee "$lab/matrix.log"
    capture after
fi

if [[ ${OMNISTORE_IMMUTABLE_PERF_MONITOR_BENCH:-0} == 1 ]]; then
    (cd "$repo/sdk/go" && go test -run '^$' -bench '^BenchmarkMonitorAllocateChunkIDRange$' -benchmem -count=3) |
        tee "$lab/monitor-range-bench.log"
fi

if [[ ${OMNISTORE_PERF_VERIFY:-0} == 1 ]]; then
    export OMNISTORE_NATIVE_E2E_REFERENCES="$lab/native-references.json"
    go test -count=1 -tags integration -run '^TestNativeWriteOnceCluster$' -v | tee "$lab/native-contract.log"
    stop_osds KILL
    start_osds restart
    wait_until osds_up
    wait_until pgs_ready
    (cd "$repo/sdk/go" && go test -count=1 -run '^Test(Native(WireAfterRestart|WriteOnceLostTCPAck)|ImmutableRejectsStringKeyRPC)$' -v) |
        tee "$lab/native-wire-restart.log"
    OMNISTORE_NATIVE_E2E_RESTART=1 go test -count=1 -tags integration -run '^TestNativeWriteOnceCluster$' -v | tee "$lab/native-restart.log"
fi
