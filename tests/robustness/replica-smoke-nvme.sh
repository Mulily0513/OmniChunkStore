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
            mark_phase fault-active
            sleep "${OMNISTORE_ROBUSTNESS_PROCESS_DOWN_SEC:-3}"
            mark_phase restart-started
            kill -CONT "$pid"
            kill -0 "$pid"
            return 0 ;;
        *) echo "unsupported RDMA workload fault: $fault" >&2; return 2 ;;
    esac
    wait "$pid" || wait_status=$?
    if [[ "$fault" == process-kill ]]; then test "$wait_status" -eq 137; fi
    if [[ "$fault" != process-kill ]]; then test "$wait_status" -eq 0 || test "$wait_status" -eq 143; fi
    unset 'osd_pids[node]'
    mark_phase fault-active
    sleep "${OMNISTORE_ROBUSTNESS_PROCESS_DOWN_SEC:-3}"
    mark_phase restart-started
    start_osd "$node" workload-restart
}

print_workload_results() {
    local file
    for file in summary.txt fault-traffic.json validate.log workload.log; do
        [[ ! -f "$OMNISTORE_TEST_RESULT_DIR/$file" ]] || cat "$OMNISTORE_TEST_RESULT_DIR/$file"
    done
}

if [[ -n "${OMNISTORE_ROBUSTNESS_GUEST_FAULT:-}" ]]; then
    export OMNISTORE_TEST_RESULT_DIR=/lab/workload-results
    export OMNISTORE_ROBUSTNESS_BACKEND=rdma-nvme
    export OMNISTORE_ROBUSTNESS_MONITORS=127.0.0.1:3333
    export OMNISTORE_ROBUSTNESS_POOL_MODE="$pool_mode"
    export OMNISTORE_ROBUSTNESS_FAULT="$OMNISTORE_ROBUSTNESS_GUEST_FAULT"
    source /lab/robustness/execute.sh
    echo RDMA_ROBUSTNESS_WORKLOAD_PASS
    return 0
fi

if [[ "${OMNISTORE_TEST_NVME_CAPACITY:-0}" == 1 ]]; then
    [[ "$pool_mode" == immutable && "$pool_id" == 1 ]]
    jq -e --arg pool "$pool_id" '.pgs[$pool].replication | .replicas == 3 and .write_acks == 3' /lab/pg.json >/dev/null
    export OMNISTORE_IMMUTABLE_CAPACITY_HISTORY=/lab/capacity-acks.json
    run_replica_case TestLiveNVMeCapacityReplicasReady before-fill
    OMNISTORE_IMMUTABLE_CAPACITY_PHASE=fill run_case TestDockerImmutableCapacityFill fill
    if ! grep -Eq 'Unknown error -28|No space left on device' /lab/osd-{0,1,2}-initial.log; then
        echo '[capacity] failed: no real NVMe OSD ENOSPC evidence' >&2
        return 1
    fi
    kill_replicas 1 2 3
    restart_replicas 1 2 3
    run_replica_case TestLiveNVMeCapacityReplicasReady after-restart
    OMNISTORE_IMMUTABLE_CAPACITY_PHASE=restart run_case TestDockerImmutableCapacityRestart restart
    echo RDMA_CAPACITY_PASS
    return 0
fi

case "$pool_mode" in
    mutable) source /lab/leader-failover-scenario.sh; run_leader_failover_scenario ;;
    immutable) source /lab/required-replica-scenario.sh; run_required_replica_scenario ;;
esac
