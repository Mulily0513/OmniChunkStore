#!/usr/bin/env bash
set -Eeuo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../.." && pwd)"
result_dir="${OMNISTORE_TEST_RESULT_DIR:?OMNISTORE_TEST_RESULT_DIR is required}"
history_path="$result_dir/history.jsonl"
pool_mode="${OMNISTORE_ROBUSTNESS_POOL_MODE:?pool mode is required}"
case "$pool_mode" in
    mutable)
        mutation=write; default_interval=10ms
        : "${OMNISTORE_ROBUSTNESS_PROCESS_DOWN_SEC:=10}"
        ;;
    immutable) mutation=put; default_interval=500ms ;;
    *) echo "[robustness] unknown pool mode: $pool_mode" >&2; exit 2 ;;
esac

backend=${OMNISTORE_ROBUSTNESS_BACKEND:-tcp-uring}
if [[ "$backend" == tcp-uring ]]; then
    compose=(docker compose -p "$OMNISTORE_COMPOSE_PROJECT" -f "$OMNISTORE_COMPOSE_FILE")
    if [[ -n "${OMNISTORE_COMPOSE_EXTRA_FILES:-}" ]]; then
        read -r -a extra_files <<<"$OMNISTORE_COMPOSE_EXTRA_FILES"
        for file in "${extra_files[@]}"; do
            [[ -n "$file" ]] && compose+=( -f "$file" )
        done
    fi
    source "$script_dir/fault/process.sh"
    source "$script_dir/fault/network.sh"
    source "$script_dir/fault/storage.sh"
    source "$repo_root/tests/lib/readiness.sh"
fi
source "$script_dir/report/report.sh"

client_service="${OMNISTORE_ROBUSTNESS_CLIENT_SERVICE:-omnistore-client}"
fault_kind="${OMNISTORE_ROBUSTNESS_FAULT:-process-kill}"
fault_service="${OMNISTORE_ROBUSTNESS_FAULT_SERVICE:-omnistore-osd-1}"
workload_duration="${OMNISTORE_ROBUSTNESS_WORKLOAD_DURATION:-90s}"
fault_delay="${OMNISTORE_ROBUSTNESS_FAULT_DELAY:-5}"
traffic_ready_timeout="${OMNISTORE_ROBUSTNESS_TRAFFIC_READY_TIMEOUT:-60}"
monitors="${OMNISTORE_ROBUSTNESS_MONITORS:-omnistore-monitor-1:3333,omnistore-monitor-2:3333,omnistore-monitor-3:3333}"
container_history=/test-results/history.jsonl
workload_pid=""
failure_phase=cluster_setup

case "$fault_kind" in
    process-kill|process-stop|pause-resume|network-isolate|storage-restart) ;;
    *) echo "[robustness] unknown fault kind: $fault_kind" >&2; exit 2 ;;
esac

stop_workload() {
    if [[ -n "$workload_pid" ]]; then
        kill "$workload_pid" 2>/dev/null || true
        wait "$workload_pid" 2>/dev/null || true
    fi
}
finish_suite() {
    local rc=$1
    if (( rc != 0 )); then
        printf 'ROBUSTNESS_WORKLOAD_FAILURE %s\n' "$failure_phase" >&2
    fi
    stop_workload
    if [[ -f "$history_path" ]]; then
        write_robustness_summary "$history_path" "$result_dir/summary.txt" "$pool_mode" "$rc"
    fi
}
if [[ "$backend" == rdma-nvme ]]; then
    trap 'status=$?; finish_suite "$status"; print_workload_results; cleanup "$status"' EXIT
else
    trap 'finish_suite "$?"' EXIT
fi

run_client_go() {
    local mode="$1"
    shift
    local command transport client_history pool_id
    if [[ "$backend" == rdma-nvme ]]; then
        command=(/lab/bin/robustness-traffic)
        transport=rdma client_history="$history_path" pool_id=$(cat /lab/pool-id)
    else
        command=("${compose[@]}" run --rm -T --no-deps -e GOMODCACHE=/go/pkg/mod
            -v "$result_dir:/test-results" --entrypoint bash "$client_service" -lc
            'cd /workspace/OmniChunkStore/tests/robustness && go run ./traffic "$@"' robustness)
        transport=tcp client_history="$container_history" pool_id=1
    fi
    "${command[@]}" "-mode=$mode" "-pool-mode=$pool_mode" "-pool-id=$pool_id" "-transport=$transport" \
        "-connections-per-osd=${OMNISTORE_SDK_CONNECTIONS_PER_OSD:-0}" \
        "-monitors=$monitors" "-history=$client_history" "$@"
}

verify_immutable_replicas() {
    local phase=$1 test_name manifest_file
    local args=("-baseline=$baseline_history")
    if [[ "$phase" == baseline ]]; then
        test_name=TestLiveImmutableBaselineReplicas manifest_file=baseline-manifest.json
        args+=("-delete-targets=$delete_targets")
    else
        test_name=TestLiveImmutableWorkloadReplicas manifest_file=replica-manifest.json
        args+=("-recovery=$recovery_history" "-delete-targets=$delete_targets" "-delete-history=$delete_history")
    fi
    local manifest="$client_results/$manifest_file" log="$result_dir/$phase-replica-validate.log"
    run_client_go "${manifest_file%.json}" "${args[@]}" >"$result_dir/$manifest_file" || return
    if [[ "$backend" == rdma-nvme ]]; then
        OMNISTORE_TEST_WORKLOAD_REPLICAS="$manifest" OMNISTORE_E2E_MONITORS="$monitors" OMNISTORE_E2E_DATA_TRANSPORT=rdma \
            OMNISTORE_TEST_WORKLOAD_FAULT_OSD="$target_osd" \
            /lab/bin/replica-contents-test -test.v -test.run "^$test_name$" -test.timeout 110s | tee "$log" || return
    else
        "${compose[@]}" run --rm -T --no-deps -v "$result_dir:/test-results" -e GOMODCACHE=/go/pkg/mod \
            -e "OMNISTORE_TEST_WORKLOAD_REPLICAS=$manifest" -e "OMNISTORE_E2E_MONITORS=$monitors" -e OMNISTORE_E2E_DATA_TRANSPORT=tcp \
            -e "OMNISTORE_TEST_WORKLOAD_FAULT_OSD=$target_osd" \
            --entrypoint bash "$client_service" -ec \
            'cd /workspace/OmniChunkStore/sdk/go && go test -mod=readonly -v -count=1 -tags=integration -timeout 110s -run "^$1$" .' \
            robustness "$test_name" | tee "$log" || return
    fi
    grep -E "^--- PASS: $test_name \\(" "$log"
}

wait_for_traffic_ready() {
    local attempt
    for attempt in $(seq 1 "$traffic_ready_timeout"); do
        if [[ -s "$history_path" ]] &&
            grep -q "\"type\":\"$mutation\".*\"status\":\"success\"" "$history_path"; then
            echo "[robustness-$pool_mode] traffic ready: an acknowledged $mutation exists"
            return 0
        fi
        if ! kill -0 "$workload_pid" 2>/dev/null; then
            echo "[robustness] workload exited before an acknowledged $mutation" >&2
            return 1
        fi
        if (( attempt == 1 || attempt % 10 == 0 )); then
            echo "[robustness] waiting for an acknowledged $mutation ($attempt/$traffic_ready_timeout)" >&2
        fi
        sleep 1
    done
    echo "[robustness] no acknowledged $mutation; refusing to inject a fault" >&2
    return 1
}

wait_for_fault_mutation_samples() {
    local active_start active_end count=0 del_count=0 required=${OMNISTORE_ROBUSTNESS_MIN_FAULT_SAMPLES:-1}
    local required_deletes=${OMNISTORE_ROBUSTNESS_MIN_DELETE_SAMPLES:-2}
    [[ "$required" =~ ^[1-9][0-9]*$ ]] || return 1
    if [[ "$pool_mode" == immutable ]]; then
        [[ "$required_deletes" =~ ^[1-9][0-9]*$ ]] || return 1
    fi
    active_start=$(jq -er 'select(.phase == "fault-active") | .time_ns' "$result_dir/fault-timeline.jsonl") || return
    local deadline=$((SECONDS + traffic_ready_timeout))
    while true; do
        active_end=$(jq -r 'select(.phase == "restart-started") | .time_ns' "$result_dir/fault-timeline.jsonl") || return
        : "${active_end:=$(date +%s%N)}"
        count=$(jq -n --arg kind "$mutation" --argjson start "$active_start" --argjson end "$active_end" '
            reduce inputs as $op (0; . + (if $op.type == $kind and $op.started_at >= $start and $op.finished_at < $end then 1 else 0 end))
        ' "$history_path" 2>/dev/null || echo 0)
        if [[ "$pool_mode" == immutable ]]; then
            del_count=$(jq -n --argjson start "$active_start" --argjson end "$active_end" '
                reduce inputs as $op (0; . + (if $op.type == "delete" and $op.started_at >= $start and $op.finished_at < $end then 1 else 0 end))
            ' "$delete_history_host" 2>/dev/null || echo 0)
            if (( count >= required && del_count >= required_deletes )); then
                echo "[robustness] observed $count completed $mutation and $del_count completed delete requests while fault was active"
                return 0
            fi
        elif (( count >= required )); then
            echo "[robustness] observed $count completed $mutation requests while fault was active"
            return 0
        fi
        if (( SECONDS >= deadline )) || ! kill -0 "$workload_pid" 2>/dev/null; then
            echo "[robustness] no sufficient completed $mutation ($count/$required) or delete ($del_count/$required_deletes) samples while fault was active" >&2
            return 1
        fi
        sleep 0.2
    done
}

mark_phase() {
    local phase=$1 evidence=${2:-}
    jq -cn --arg phase "$phase" --arg fault "$fault_kind" --arg target "$fault_service" \
        --arg evidence "$evidence" \
        --arg backend "$backend" --argjson time_ns "$(date +%s%N)" \
        '{phase:$phase, fault:$fault, target:$target, backend:$backend, time_ns:$time_ns, evidence:$evidence}' \
        | tee -a "$result_dir/fault-timeline.jsonl"
}

mkdir -p "$result_dir"
client_results=$(dirname "$container_history")
if [[ "$backend" == rdma-nvme ]]; then client_results=$result_dir; fi
baseline_history="$client_results/baseline-history.jsonl"
delete_targets="$client_results/delete-targets.jsonl"
delete_history="$client_results/delete-history.jsonl"
delete_history_host="$result_dir/delete-history.jsonl"
recovery_history="$client_results/recovery-history.jsonl"
[[ "$fault_service" =~ ^omnistore-osd-([1-3])$ ]]
target_osd=${BASH_REMATCH[1]}
if [[ "$backend" == rdma-nvme ]]; then
    cp /lab/pg.json "$result_dir/topology-before.json"
    policy_pool=$(cat /lab/pool-id)
else
    "${compose[@]}" run --rm -T --no-deps --entrypoint bash "$client_service" -ec '
        root=/workspace/OmniChunkStore
        sed "s#\"mon_rpc_address\": \"[^\"]*\"#\"mon_rpc_address\": \"$1\"#" \
            "$root/deploy/docker/config/examples/docker/omnistore-client.json" >/tmp/robustness-cli.json
        exec "$root/build/bin/omnistorectl" --config=/tmp/robustness-cli.json pg list --output json
    ' robustness "${OMNISTORE_TEST_MONITOR_HOST:-omnistore-monitor-1}" </dev/null >"$result_dir/topology-before.json"
    policy_pool=1
fi
if ! jq -e --arg pool "$policy_pool" --argjson osd "$target_osd" --arg mode "$pool_mode" '
    .pgs[$pool] as $map | ($map.pi // []) as $pgs |
    ($pgs | length > 0) and
    all($pgs[]; (.osdid | sort) == [1,2,3] and (.osdid | index($osd) != null) and
        ((.mode // 0) == (if $mode == "immutable" then 1 else 0 end))) and
    ($mode == "mutable" or ($map.replication | .replicas == 3 and .write_acks == 3))
' "$result_dir/topology-before.json" >/dev/null; then
    echo "[robustness] unexpected test pool topology; cannot determine fault safety/availability policy" >&2
    exit 1
fi
read_only_fault=false
rw_fault=false
if [[ "$pool_mode" == immutable ]]; then
    read_only_fault=true
else
    rw_fault=true
fi
failure_phase=baseline_validation
mark_phase baseline
baseline_args=(-workers=16)
if [[ "$pool_mode" == mutable ]]; then
    baseline_keys="$client_results/mutable-baseline-keys.txt"
    if [[ "$backend" == rdma-nvme ]]; then
        OMNISTORE_TEST_MUTABLE_BASELINE_KEYS="$baseline_keys" OMNISTORE_TEST_MUTABLE_BASELINE_POOL="$policy_pool" \
            OMNISTORE_E2E_MONITORS="$monitors" OMNISTORE_E2E_DATA_TRANSPORT=rdma \
            /lab/bin/replica-contents-test -test.v -test.run '^TestLiveMutableBaselineKeys$' -test.timeout 30s \
            | tee "$result_dir/mutable-baseline-keys.log"
    else
        "${compose[@]}" run --rm -T --no-deps -v "$result_dir:/test-results" -e GOMODCACHE=/go/pkg/mod \
            -e "OMNISTORE_TEST_MUTABLE_BASELINE_KEYS=$baseline_keys" -e "OMNISTORE_TEST_MUTABLE_BASELINE_POOL=$policy_pool" \
            -e "OMNISTORE_E2E_MONITORS=$monitors" -e OMNISTORE_E2E_DATA_TRANSPORT=tcp \
            --entrypoint bash "$client_service" -ec '
                cd /workspace/OmniChunkStore/sdk/go
                go test -mod=readonly -v -count=1 -tags=integration -timeout 30s -run "^TestLiveMutableBaselineKeys$" .
            ' | tee "$result_dir/mutable-baseline-keys.log"
    fi
    grep -E '^--- PASS: TestLiveMutableBaselineKeys \(' "$result_dir/mutable-baseline-keys.log"
    diff -u <(jq -r --arg pool "$policy_pool" '.pgs[$pool].pi[] | "\($pool).\(.pgid // 0)"' \
        "$result_dir/topology-before.json" | LC_ALL=C sort) \
        <(cut -f1 "$result_dir/mutable-baseline-keys.txt" | LC_ALL=C sort)
    baseline_args=("-baseline-keys=$baseline_keys")
fi
run_client_go seed -dataset=baseline "${baseline_args[@]}" "-history=$baseline_history" | tee "$result_dir/baseline-seed.log"
run_client_go validate "-history=$baseline_history" | tee "$result_dir/baseline-before.log"
if [[ "$pool_mode" == immutable ]]; then
    run_client_go seed -dataset=delete "-workers=${OMNISTORE_ROBUSTNESS_DELETE_TARGETS:-16}" "-history=$delete_targets" | tee "$result_dir/delete-seed.log"
    run_client_go validate "-history=$delete_targets" | tee "$result_dir/delete-before.log"
    verify_immutable_replicas baseline
fi
failure_phase=workload_not_effective
echo "[robustness-$pool_mode] fault=$fault_kind service=$fault_service duration=$workload_duration"
workload_extra_args=()
if [[ "$pool_mode" == immutable ]]; then
    workload_extra_args+=("-delete-targets=$delete_targets" "-delete-history=$delete_history" "-timeline=$client_results/fault-timeline.jsonl" "-delete-interval=${OMNISTORE_ROBUSTNESS_DELETE_INTERVAL:-200ms}")
fi
run_client_go workload "-duration=$workload_duration" \
    "-baseline=$baseline_history" \
    "${workload_extra_args[@]}" \
    "-seed=${SEED:-1}" \
    "-workers=${OMNISTORE_ROBUSTNESS_WORKERS:-4}" \
    "-interval=${OMNISTORE_ROBUSTNESS_INTERVAL:-$default_interval}" \
    "-request-timeout=${OMNISTORE_ROBUSTNESS_REQUEST_TIMEOUT:-2s}" \
    "-max-retries=${OMNISTORE_ROBUSTNESS_MAX_RETRIES:-2}" >"$result_dir/workload.log" 2>&1 &
workload_pid=$!
sleep "$fault_delay"
wait_for_traffic_ready
failure_phase=fault_injection_or_removal
mark_phase fault-injecting

# A running process is necessary but not sufficient for traffic during faults;
# the durable-history gate above prevents empty/vacuous recovery checks.
if [[ "$backend" == rdma-nvme ]]; then
    guest_restart_during_workload "$fault_kind" "$fault_service"
    mark_phase fault-ended "target OSD resumed or restarted"
    failure_phase=recovery
    wait_for_pool
    probe_workload_replicas after-rejoin
else
    case "$fault_kind" in
        process-kill) fault_process_restart "$fault_service" SIGKILL ;;
        process-stop) fault_process_restart "$fault_service" SIGTERM ;;
        pause-resume) fault_process_pause "$fault_service" ;;
        network-isolate) fault_network_isolate "$fault_service" "${OMNISTORE_ROBUSTNESS_NETWORK_DURATION:-10}" ;;
        storage-restart) fault_storage_restart "$fault_service" ;;
    esac
    mark_phase fault-ended "target container running or attachment restored"
    failure_phase=recovery
    wait_for_osd_ready 1 2 3
    wait_for_active_pg
fi
mark_phase recovered "all expected OSDs and PGs ready"
validation_status=0
policy_status=0
failure_phase=validation
if ! wait "$workload_pid"; then
    failure_phase=workload_execution
    validation_status=1
fi
workload_pid=""
mark_phase validating
run_client_go validate "-history=$baseline_history" | tee "$result_dir/baseline-after.log" || validation_status=1
if run_client_go seed -dataset=recovery "-history=$recovery_history" | tee "$result_dir/recovery-seed.log"; then
    run_client_go validate "-history=$recovery_history" | tee "$result_dir/recovery-validate.log" || validation_status=1
else
    validation_status=1
fi
report_extra_args=()
if [[ "$pool_mode" == immutable ]]; then
    if run_client_go delete-recover "-delete-targets=$delete_targets" "-delete-history=$delete_history" | tee "$result_dir/delete-recover.log"; then
        run_client_go validate "-delete-targets=$delete_targets" "-history=$delete_history" | tee "$result_dir/delete-validate.log" || validation_status=1
    else
        validation_status=1
    fi
    report_extra_args+=("-delete-history=$delete_history" "-fault-min-delete-samples=${OMNISTORE_ROBUSTNESS_MIN_DELETE_SAMPLES:-2}")
fi
run_client_go report "-timeline=$client_results/fault-timeline.jsonl" \
    "-baseline=$client_results/baseline-reads.jsonl" "-recovery=$recovery_history" "-fault-read-only=$read_only_fault" \
    "${report_extra_args[@]}" \
    "-fault-rw=$rw_fault" \
    "-election-grace=${OMNISTORE_ROBUSTNESS_ELECTION_GRACE:-6s}" \
    "-fault-min-samples=${OMNISTORE_ROBUSTNESS_MIN_FAULT_SAMPLES:-1}" \
    "-fault-min-success=${OMNISTORE_ROBUSTNESS_MIN_FAULT_SUCCESS:-1}" \
    "-max-success-gap=${OMNISTORE_ROBUSTNESS_MAX_SUCCESS_GAP:-4s}" \
    "-recovery-timeout=${OMNISTORE_ROBUSTNESS_RECOVERY_TIMEOUT:-90s}" \
    | tee "$result_dir/fault-traffic.json" || policy_status=1
if [[ "$pool_mode" == mutable ]]; then
    run_client_go concurrent "-history=$client_results/concurrent-history.jsonl" "-seed=${SEED:-1}" \
        | tee "$result_dir/concurrent-validate.log" || validation_status=1
fi
run_client_go validate "-request-timeout=${OMNISTORE_ROBUSTNESS_REQUEST_TIMEOUT:-2s}" \
    "-max-retries=${OMNISTORE_ROBUSTNESS_MAX_RETRIES:-2}" | tee "$result_dir/validate.log" || validation_status=1
if [[ "$pool_mode" == immutable ]]; then
    verify_immutable_replicas recovery || validation_status=1
elif (( validation_status == 0 )); then
    source "$script_dir/mutable/replica-check.sh"
    verify_mutable_replicas >"$result_dir/mutable-replica-validation.log" 2>&1 || validation_status=1
    cat "$result_dir/mutable-replica-validation.log"
fi
if (( validation_status != 0 || policy_status != 0 )); then exit 1; fi
echo "[robustness-$pool_mode] passed; artifacts: $result_dir"
