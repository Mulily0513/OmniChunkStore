#!/usr/bin/env bash
set -euo pipefail
cd /lab
ulimit -c 0
pool_mode=${OMNISTORE_NVME_POOL_MODE:-immutable}
shards=1
pg_count=2
if [[ "${OMNISTORE_TEST_RDMA_SHARED_READ_SLOT_FALLBACK:-0}" == 1 ]]; then
    pg_count=1
fi
if [[ ${1:-} == integration ]]; then
    source /lab/integration-topology.sh
    shards=$integration_shards
    pg_count=$integration_pgs
    printf '[integration] backend=rdma-nvme transport=rdma storage=nvme pool=%s osds=3 shards_per_osd=%s pgs=%s replicas=%s\n' \
        "$pool_mode" "$shards" "$pg_count" "$integration_replicas"
fi
case "$pool_mode" in
    mutable) pool_mode_id=0 ;;
    immutable) pool_mode_id=1 ;;
    *) echo "invalid RDMA lab pool mode: $pool_mode" >&2; exit 2 ;;
esac

declare -a osd_pids=()
cleanup() {
    local status="${1:-$?}"
    if (( status != 0 )); then
        for log in monitor-console.log monitor.log osds.log pg.json mkfs-*.log osd-*.log; do
            [[ ! -f "$log" ]] || { echo "=== $log ==="; tail -50 "$log"; }
        done
    fi
    kill -CONT "${osd_pids[@]}" 2>/dev/null || true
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
"${ctl[@]}" cluster set noout

start_osd() {
    local node=$1 phase=$2 bdf log
    bdf=$(cat "osd-$node/disk")
    log="osd-$node-$phase.log"
    OMNISTORE_CORE_ID="$((node * shards))" /lab/bin/chunkserver -A "$bdf" --iova-mode pa -C "/lab/osd-$node.json" -N 0 >"$log" 2>&1 &
    osd_pids[$node]=$!
    for attempt in {1..40}; do
        grep -q 'is booted' "$log" && break
        if ! kill -0 "${osd_pids[$node]}"; then tail -40 "$log"; return 1; fi
        sleep 1
    done
    for ((shard=0; shard<shards; shard++)); do
        grep -F "Started RDMA RPC server on shard $shard," "$log" || return 1
    done
    if grep -Fq 'Started TCP RPC server' "$log"; then return 1; fi
    grep -q 'is booted' "$log"
}

for node in 0 1 2; do
    bdf=$(cat "osd-$node/disk")
    if ! OMNISTORE_CORE_ID="$((node * shards))" /lab/bin/chunkserver -A "$bdf" --iova-mode pa -C "/lab/osd-$node.json" --mkfs -S "$shards" -N 0 >"mkfs-$node.log" 2>&1; then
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

"${ctl[@]}" pool create --name rxe-nvme --mode "$pool_mode" --failure-domain osd --pg-count "$pg_count" --pg-size 3
pg_check='(.pools | to_entries) as $pools | (.pgs[$pools[0].key].pi // []) as $pgs | ($pools | length) == 1 and $pools[0].value == "rxe-nvme" and ($pgs | length) == $count and all($pgs[]; (.mode // 0) == $mode and .state == 2 and (.osdid|sort) == [1,2,3])'
wait_for_pool() {
    local attempt
    for attempt in {1..60}; do
        if "${ctl[@]}" pg list --output json >pg.json &&
            "${ctl[@]}" osd list --output json >osds.log &&
            jq -e --argjson mode "$pool_mode_id" --argjson count "$pg_count" "$pg_check" pg.json >/dev/null &&
            jq -e '[.osds[] | select(.isup and .isin) | .osdid] | sort == [1,2,3]' osds.log >/dev/null; then
            cat pg.json osds.log
            return 0
        fi
        sleep 1
    done
    return 1
}
wait_for_pool

jq -er '.pools | keys[0]' pg.json >/lab/pool-id.tmp
mv /lab/pool-id.tmp /lab/pool-id
case "${1:-}" in
    integration) source /lab/integration.sh ;;
    replica-smoke) source /lab/replica-smoke-nvme.sh ;;
    rdma-lifecycle) source /lab/rdma-lifecycle.sh ;;
    write-interrupt) source /lab/rdma-write-interrupt.sh ;;
    *) echo "invalid RDMA lab scenario: $1" >&2; exit 2 ;;
esac
