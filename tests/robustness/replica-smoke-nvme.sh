export OMNISTORE_E2E_MONITORS=127.0.0.1:3333 OMNISTORE_E2E_DATA_TRANSPORT=rdma
pool_id=$(cat /lab/pool-id)
result_dir=/lab
export OMNISTORE_NATIVE_E2E_POOL_ID="$pool_id" OMNISTORE_E2E_POOL_ID="$pool_id"
export OMNISTORE_NODE_TEST_POOL="$pool_id" OMNISTORE_GO_SDK_E2E=1
export OMNISTORE_NATIVE_E2E_REFERENCES=/lab/native-refs.json OMNISTORE_E2E_REQUIRE_SPLIT=1

run_case() {
    local test_name="$1"
    local log="$result_dir/$test_name-${2:-${OMNISTORE_NATIVE_E2E_RESTART:-baseline}}.log"
    /lab/bin/native-sdk-test -test.v -test.run "^$test_name$" -test.timeout 150s | tee "$log"
    grep -E "^--- PASS: ${test_name} \\(" "$log"
}

run_replica_case() {
    local test_name=$1
    local log="$result_dir/$test_name-$2.log"
    OMNISTORE_TEST_PARTIAL_DELETE_REF=/lab/partial-delete-ref.json \
        OMNISTORE_TEST_CORRUPTION_REF=/lab/corruption-ref.json \
        /lab/bin/replica-contents-test -test.v -test.run "^$test_name$" -test.timeout 45s | tee "$log"
    grep -E "^--- PASS: ${test_name} \\(" "$log"
}

kill_replicas() {
    local osd pid
    for osd in "$@"; do
        pid=${osd_pids[osd-1]}
        kill -KILL "$pid"
        if wait "$pid"; then
            echo "OSD $osd exited without SIGKILL" >&2
            return 1
        else
            test "$?" -eq 137
        fi
        unset 'osd_pids[osd-1]'
    done
}

start_replicas() {
    local osd
    if (( $# == 0 )); then set -- 1 2 3; fi
    for osd in "$@"; do start_osd "$((osd-1))" restart; done
}

restart_replicas() {
    start_replicas "$@"
    wait_for_pool
    if [[ "${OMNISTORE_TEST_REPLICA_CORRUPTION:-0}" == 1 ]]; then
        OMNISTORE_TEST_RDMA_REPLICA_PROBE=1 run_replica_case TestLiveImmutableRDMAReplicasReady rejoin
    fi
}

read_pg_map() {
    "${ctl[@]}" --timeout 2s pg list --output json
}

guest_restart_during_workload() {
    local fault="$1" service="$2" node pid wait_status=0
    [[ "$service" =~ ^omnistore-osd-([1-3])$ ]]
    node=$((BASH_REMATCH[1]-1))
    pid=${osd_pids[node]}
    case "$fault" in
        process-kill) kill -KILL "$pid" ;;
        process-stop|storage-restart) kill -TERM "$pid" ;;
        pause-resume)
            kill -STOP "$pid"
            timeout 3 bash -c 'until awk '\''$1 == "State:" && $2 == "T" { stopped=1 } END { exit !stopped }'\'' "/proc/$1/status"; do sleep 0.05; done' verify-peer "$pid"
            mark_phase fault-active "verified PID $pid in /proc state T"
            sleep "${OMNISTORE_ROBUSTNESS_PROCESS_DOWN_SEC:-3}"
            if ! wait_for_fault_mutation_samples; then
                kill -CONT "$pid"
                return 1
            fi
            mark_phase restart-started
            kill -CONT "$pid"
            kill -0 "$pid"
            timeout 3 bash -c 'until awk '\''$1 == "State:" && $2 !~ /^[TtZ]/ { resumed=1 } END { exit !resumed }'\'' "/proc/$1/status"; do sleep 0.05; done' verify-peer "$pid"
            return 0 ;;
        *) echo "unsupported RDMA workload fault: $fault" >&2; return 2 ;;
    esac
    wait "$pid" || wait_status=$?
    if [[ "$fault" == process-kill ]]; then test "$wait_status" -eq 137; fi
    if [[ "$fault" != process-kill ]]; then test "$wait_status" -eq 0 || test "$wait_status" -eq 143; fi
    unset 'osd_pids[node]'
    mark_phase fault-active "wait confirmed PID $pid exited with status $wait_status"
    sleep "${OMNISTORE_ROBUSTNESS_PROCESS_DOWN_SEC:-3}"
    if ! wait_for_fault_mutation_samples; then
        failure_phase=workload_not_effective
        start_osd "$node" workload-restart
        return 1
    fi
    mark_phase restart-started
    start_osd "$node" workload-restart
}

print_workload_results() {
    local file
    for file in summary.txt fault-traffic.json validate.log workload.log; do
        [[ ! -f "$OMNISTORE_TEST_RESULT_DIR/$file" ]] || cat "$OMNISTORE_TEST_RESULT_DIR/$file"
    done
}

probe_workload_replicas() {
    if [[ "$pool_mode" == immutable ]]; then
        OMNISTORE_TEST_RDMA_REPLICA_PROBE=1 run_replica_case TestLiveImmutableRDMAReplicasReady "$1"
    fi
}

if [[ -n "${OMNISTORE_ROBUSTNESS_GUEST_FAULT:-}" ]]; then
    export OMNISTORE_TEST_RESULT_DIR=/lab/workload-results
    export OMNISTORE_ROBUSTNESS_BACKEND=rdma-nvme
    export OMNISTORE_ROBUSTNESS_MONITORS=127.0.0.1:3333
    export OMNISTORE_ROBUSTNESS_POOL_MODE="$pool_mode"
    export OMNISTORE_ROBUSTNESS_FAULT="$OMNISTORE_ROBUSTNESS_GUEST_FAULT"
    probe_workload_replicas before-workload
    source /lab/robustness/execute.sh
    echo RDMA_ROBUSTNESS_WORKLOAD_PASS
    return 0
fi

if [[ "${OMNISTORE_TEST_RDMA_SHARED_READ_SLOT_FALLBACK:-0}" == 1 ]]; then
    [[ "$pool_mode" == immutable && "$pool_id" == 1 ]]
    jq -e --arg pool "$pool_id" '.pgs[$pool] | (.pi | length == 1) and
        (.replication | .replicas == 3 and .write_acks == 3)' /lab/pg.json >/dev/null
    test_name=TestLiveRDMASharedReadSlotFallback
    log="$result_dir/$test_name.log"
    OMNISTORE_IMMUTABLE_TEST_MONITOR=127.0.0.1:3333 \
        OMNISTORE_IMMUTABLE_TEST_POOL="$pool_id" OMNISTORE_IMMUTABLE_TEST_TRANSPORT=rdma \
        /lab/bin/replica-contents-test -test.v -test.run "^$test_name$" -test.timeout 90s | tee "$log"
    grep -E "^--- PASS: ${test_name} \\(" "$log"
    echo RDMA_SHARED_READ_SLOT_FALLBACK_PASS
    return 0
fi

if [[ "${OMNISTORE_TEST_NVME_CAPACITY:-0}" == 1 ]]; then
    [[ "$pool_mode" == immutable && "$pool_id" == 1 ]]
    jq -e --arg pool "$pool_id" '.pgs[$pool].replication | .replicas == 3 and .write_acks == 3' /lab/pg.json >/dev/null
    export OMNISTORE_IMMUTABLE_CAPACITY_HISTORY=/lab/capacity-acks.json
    OMNISTORE_TEST_RDMA_REPLICA_PROBE=1 run_replica_case TestLiveImmutableRDMAReplicasReady before-fill
    OMNISTORE_IMMUTABLE_CAPACITY_PHASE=fill run_case TestDockerImmutableCapacityFill fill
    if ! grep -Eq 'Unknown error -28|No space left on device' /lab/osd-{0,1,2}-initial.log; then
        echo '[capacity] failed: no real NVMe OSD ENOSPC evidence' >&2
        return 1
    fi
    kill_replicas 1 2 3
    restart_replicas 1 2 3
    OMNISTORE_TEST_RDMA_REPLICA_PROBE=1 run_replica_case TestLiveImmutableRDMAReplicasReady after-restart
    OMNISTORE_IMMUTABLE_CAPACITY_PHASE=restart run_case TestDockerImmutableCapacityRestart restart
    echo RDMA_CAPACITY_PASS
    return 0
fi

if [[ "${OMNISTORE_TEST_REPLICA_CORRUPTION:-0}" == 1 ]]; then
    [[ "$pool_mode" == immutable && "${osd_pids[2]:-}" != '' ]]
    mutate_replica_disk() (
        local bdf device node attempt
        local -a namespace
        if [[ -n "${osd_pids[2]:-}" ]]; then
            echo "OSD 3 is still registered as PID ${osd_pids[2]}" >&2
            return 1
        fi
        read -r bdf </lab/osd-2/disk
        if [[ "$bdf" != 0000:00:08.0 ]]; then
            echo "unexpected test disk BDF: $bdf" >&2
            return 1
        fi
        device="/sys/bus/pci/devices/$bdf"
        if [[ "$(basename "$(readlink "$device/driver")")" != vfio-pci ]]; then
            echo "expected $bdf to be bound to vfio-pci before the disk fault" >&2
            lspci -k -s "$bdf" >&2
            return 1
        fi
        modprobe nvme
        echo "$bdf" >"$device/driver/unbind"
        trap 'echo vfio-pci >"$device/driver_override"; if [[ -L "$device/driver" ]]; then echo "$bdf" >"$device/driver/unbind"; fi; echo "$bdf" >/sys/bus/pci/drivers_probe; [[ "$(basename "$(readlink "$device/driver")")" == vfio-pci ]]' EXIT
        echo nvme >"$device/driver_override"
        echo "$bdf" >/sys/bus/pci/drivers_probe
        shopt -s nullglob
        for attempt in {1..40}; do
            namespace=("$device"/nvme/nvme*/nvme*n1)
            if (( ${#namespace[@]} == 1 )); then
                node="/dev/${namespace[0]##*/}"
                if [[ -b "$node" ]]; then
                    if [[ "$(xargs <"${namespace[0]%/*}/serial")" != omnilab2 ]] ||
                        [[ "$(basename "$(readlink "$device/driver")")" != nvme ]]; then
                        echo "unexpected NVMe driver or serial for $bdf ($node)" >&2
                        return 1
                    fi
                    python3 /lab/immutable-disk-byte.py "$node" "$1"
                    return
                fi
            fi
            sleep 0.25
        done
        echo "NVMe namespace for $bdf did not appear" >&2
        ls -l "$device/driver" "$device/nvme" >&2
        return 1
    )
    source /lab/disk-corruption-scenario.sh
    OMNISTORE_TEST_RDMA_REPLICA_PROBE=1 run_replica_case TestLiveImmutableRDMAReplicasReady prepare
    run_disk_corruption_scenario
    return 0
fi

case "$pool_mode" in
    mutable) source /lab/leader-failover-scenario.sh; run_leader_failover_scenario ;;
    immutable) source /lab/required-replica-scenario.sh; run_required_replica_scenario ;;
esac
