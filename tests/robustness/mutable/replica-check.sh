#!/usr/bin/env bash

inspect_mutable_test_disk() (
    set -euo pipefail
    ulimit -c 0 || return
    local backend=$1 directory=$2 manifest=$3 binary=$4 address config bdev
    local -a args
    test -x "$binary" || return 1
    [[ $(<"$directory/core_size") == 1 && $(<"$directory/bdev_type") == "$backend" ]] || return 1
    read -r address <"$directory/disk" || return
    config=$(mktemp) || return
    trap 'rm -f -- "$config"' EXIT
    case "$backend" in
        uring)
            [[ "$directory" =~ ^/var/lib/omnistore/osd-[1-3]$ && "$address" == "$directory/file" && -f "$address" && ! -L "$address" ]] || return 1
            jq -n --arg address "$address" '{subsystems:[{subsystem:"bdev",config:[{method:"bdev_uring_create",params:{name:"uring0",filename:$address,block_size:512}}]}]}' >"$config" || return
            args=(--no-huge --no-pci -s 2048) bdev=uring0
            ;;
        nvme)
            [[ "$directory" =~ ^/lab/osd-[0-2]$ && "$address" == "0000:00:0$((6+${directory##*-})).0" ]] || return 1
            [[ $(<"/sys/bus/pci/devices/$address/vendor") == 0x1b36 && $(<"/sys/bus/pci/devices/$address/device") == 0x0010 ]] || return 1
            jq -n --arg address "$address" '{subsystems:[{subsystem:"bdev",config:[{method:"bdev_nvme_attach_controller",params:{name:"nvme0",trtype:"pcie",traddr:$address}}]}]}' >"$config" || return
            args=(-A "$address" --iova-mode pa -s 1024) bdev=nvme0n1
            ;;
        *) return 2 ;;
    esac
    OMNISTORE_TEST_MUTABLE_BDEV="$bdev" OMNISTORE_TEST_MUTABLE_REPLICA_LAYOUT="$directory/disk" \
        OMNISTORE_TEST_MUTABLE_REPLICA_EXPECT="$manifest" timeout -k 10 90 \
        "$binary" -m 0x1 --json "$config" "${args[@]}"
)

mutable_replica_metrics() {
    local osd=$1
    if [[ "$backend" == rdma-nvme ]]; then
        curl -fsS --max-time 3 "http://127.0.0.1:$((19109+osd))/metrics"
    else
        "${compose[@]}" exec -T "omnistore-osd-$osd" curl -fsS --max-time 3 http://127.0.0.1:9100/metrics
    fi
}

wait_mutable_replica_convergence() {
    local pg_ids=$1 deadline=$((SECONDS+45)) osd ready
    while (( SECONDS < deadline )); do
        ready=1
        for osd in 1 2 3; do
            if ! mutable_replica_metrics "$osd" >"$result_dir/mutable-raft-$osd.prom.txt"; then ready=0; fi
        done
        if (( ready )) && awk -v pool="$policy_pool" -v ids="$pg_ids" '
            /^omnistore_chunkserver_raft_pg_(role|apply_lag|commit_lag)\{/ && index($1, "pool_id=\"" pool "\"") && match($1, /pg_id="[0-9]+"/) {
                pg = substr($1, RSTART+7, RLENGTH-8)
                if ($1 ~ /^omnistore_chunkserver_raft_pg_apply_lag/ && $2 == 0) applied[FILENAME, pg]++
                if ($1 ~ /^omnistore_chunkserver_raft_pg_commit_lag/ && $2 == 0) committed[FILENAME, pg]++
                if ($1 ~ /^omnistore_chunkserver_raft_pg_role/ && $2 == 1) {
                    if (index($1, "state=\"leader\"")) leaders[pg]++
                    else if (!index($1, "state=\"follower\"")) next
                    roles[FILENAME, pg]++
                }
            }
            END {
                count = split(ids, pgs, " ")
                if (!count) exit 1
                for (index_pg = 1; index_pg <= count; ++index_pg) {
                    pg = pgs[index_pg]
                    if (leaders[pg] != 1) exit 1
                    for (file = 1; file < ARGC; ++file)
                        if (applied[ARGV[file], pg] != 1 || committed[ARGV[file], pg] != 1 || roles[ARGV[file], pg] != 1) exit 1
                }
            }' "$result_dir"/mutable-raft-{1,2,3}.prom.txt; then return 0; fi
        sleep 1
    done
    echo '[robustness] Mutable Raft roles or local commit/apply progress did not converge' >&2
    return 1
}

verify_mutable_replicas() {
    local manifest="$result_dir/mutable-replica-manifest.txt" pg_ids osd pid container status stopped
    local -a containers=()
    pg_ids=$(jq -er --arg pool "$policy_pool" '.pgs[$pool].pi | map(.pgid // 0 | tostring) | join(" ")' "$result_dir/topology-before.json") || return
    run_client_go mutable-replica-manifest "-baseline=$baseline_history" "-recovery=$recovery_history" >"$manifest" || return
    wait_mutable_replica_convergence "$pg_ids" || return
    if [[ "$backend" == rdma-nvme ]]; then
        kill -TERM "${osd_pids[@]}" || return
        for osd in 1 2 3; do
            pid=${osd_pids[osd-1]}
            timeout 60 bash -c 'while kill -0 "$1" 2>/dev/null; do sleep 0.25; done' wait-osd "$pid" || return
            status=0
            wait "$pid" || status=$?
            unset 'osd_pids[osd-1]'
            printf 'OSD %s PID %s exited %s\n' "$osd" "$pid" "$status"
            [[ "$status" == 0 ]] || return 1
        done
    else
        for osd in 1 2 3; do
            container=$("${compose[@]}" ps -q "omnistore-osd-$osd") || return
            [[ -n "$container" ]] || return 1
            containers+=("$container")
        done
        docker kill --signal=TERM "${containers[@]}" || return
        for container in "${containers[@]}"; do
            stopped=$(timeout 60 docker wait "$container") || return
            printf 'OSD container %s exited %s\n' "$container" "$stopped"
            [[ "$stopped" == 0 ]] || return 1
        done
    fi
    for osd in 1 2 3; do
        if [[ "$backend" == rdma-nvme ]]; then
            inspect_mutable_test_disk nvme "/lab/osd-$((osd-1))" "$manifest" /lab/bin/mutable_replica_check \
                >"$result_dir/mutable-replica-$osd.log" 2>&1 || return
        else
            "${compose[@]}" run --rm -T --no-deps -v "$result_dir:/test-results:ro" --entrypoint bash "omnistore-osd-$osd" -ec '
                cd /workspace/OmniChunkStore
                source tests/robustness/mutable/replica-check.sh
                inspect_mutable_test_disk uring "/var/lib/omnistore/osd-$1" /test-results/mutable-replica-manifest.txt build/tests/mutable_replica_check
            ' replica-check "$osd" >"$result_dir/mutable-replica-$osd.log" 2>&1 || return
        fi
        grep -qxF MUTABLE_LOCAL_REPLICA_CONTENTS_PASS "$result_dir/mutable-replica-$osd.log" || return
        awk -F '\t' '$1 == "verified"' "$result_dir/mutable-replica-$osd.log" | LC_ALL=C sort >"$result_dir/mutable-replica-$osd.txt" || return
        diff -u <(LC_ALL=C sort "$manifest") <(cut -f3- "$result_dir/mutable-replica-$osd.txt" | LC_ALL=C sort) || return
        diff -u <(LC_ALL=C sort "$result_dir/mutable-baseline-keys.txt") \
            <(awk -F '\t' '$3 ~ /^robustness\/baseline-/ {print $2 "\t" $3}' \
                "$result_dir/mutable-replica-$osd.txt" | LC_ALL=C sort) || return
        if (( osd != 1 )); then
            diff -u "$result_dir/mutable-replica-1.txt" "$result_dir/mutable-replica-$osd.txt" || return
        fi
    done
    echo MUTABLE_REPLICA_CONVERGENCE_PASS
}
