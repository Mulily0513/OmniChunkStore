#!/usr/bin/env bash
set -euo pipefail
cd /lab
ulimit -c 0
pool_mode=${OMNISTORE_NVME_POOL_MODE:-immutable}
case "$pool_mode" in
    mutable) pool_mode_id=0 ;;
    immutable) pool_mode_id=1 ;;
    *) echo "invalid RDMA lab pool mode: $pool_mode" >&2; exit 2 ;;
esac

declare -a osd_pids=()
cleanup() {
    local status=$?
    if (( status != 0 )); then
        for log in monitor-console.log osds.log pg.json mkfs-*.log osd-*-initial.log; do
            [[ ! -f "$log" ]] || { echo "=== $log ==="; tail -50 "$log"; }
        done
    fi
    kill -TERM "${osd_pids[@]}" "$monitor_pid" 2>/dev/null || true
    wait || true
}
ctl=(/lab/bin/omnistorectl --monitor 127.0.0.1:3333)
/lab/bin/monitor -conf=/lab/monitor.json -id=monitor1 -max-core=1 >monitor-console.log 2>&1 &
monitor_pid=$!
trap cleanup EXIT
for attempt in {1..30}; do
    "${ctl[@]}" osd list >osds.log 2>&1 && break
    grep -q noOsdsExist osds.log && break
    kill -0 "$monitor_pid"
    sleep 1
done

start_osd() {
    local node=$1 phase=$2 bdf log
    bdf=$(cat "osd-$node/disk")
    log="osd-$node-$phase.log"
    OMNISTORE_CORE_ID="$node" /lab/bin/chunkserver -A "$bdf" --iova-mode pa -C "/lab/osd-$node.json" -N 0 >"$log" 2>&1 &
    osd_pids[$node]=$!
    for attempt in {1..40}; do
        grep -q 'is booted' "$log" && break
        if ! kill -0 "${osd_pids[$node]}"; then tail -40 "$log"; return 1; fi
        sleep 1
    done
    grep -F 'Started RDMA RPC server' "$log"
    if grep -Fq 'Started TCP RPC server' "$log"; then return 1; fi
    grep -q 'is booted' "$log"
}

for node in 0 1 2; do
    bdf=$(cat "osd-$node/disk")
    if ! OMNISTORE_CORE_ID="$node" /lab/bin/chunkserver -A "$bdf" --iova-mode pa -C "/lab/osd-$node.json" --mkfs -S 1 -N 0 >"mkfs-$node.log" 2>&1; then
        tail -40 "mkfs-$node.log"
        exit 1
    fi
    grep -xF nvme "osd-$node/bdev_type"
    "${ctl[@]}" osd register "$(<"osd-$node/osd_uuid")" "127.0.0.1:$((19300+node))"
    start_osd "$node" initial
done

for attempt in {1..40}; do
    if "${ctl[@]}" osd list --output json >osds.log 2>&1 &&
        jq -e '[.osds[] | select(.isup and .isin)] | length == 3' osds.log >/dev/null; then
        break
    fi
    sleep 1
done
jq -e '[.osds[] | select(.isup and .isin)] | length == 3' osds.log >/dev/null

"${ctl[@]}" pool create --name rxe-nvme --mode "$pool_mode" --failure-domain osd --pg-count 2 --pg-size 3
pg_check='(.pools | to_entries) as $pools | (.pgs[$pools[0].key].pi // []) as $pgs | ($pools | length) == 1 and $pools[0].value == "rxe-nvme" and ($pgs | length) == 2 and all($pgs[]; (.mode // 0) == $mode and .state == 2 and (.osdid|sort) == [1,2,3])'
for attempt in {1..60}; do
    "${ctl[@]}" pg list --output json >pg.json
    if jq -e --argjson mode "$pool_mode_id" "$pg_check" pg.json >/dev/null; then break; fi
    sleep 1
done
jq -e --argjson mode "$pool_mode_id" "$pg_check" pg.json
cat pg.json
"${ctl[@]}" osd list

jq -er '.pools | keys[0]' pg.json >/lab/pool-id.tmp
mv /lab/pool-id.tmp /lab/pool-id
wait "$monitor_pid"
