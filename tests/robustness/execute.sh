#!/usr/bin/env bash
set -Eeuo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../.." && pwd)"
result_dir="${OMNISTORE_TEST_RESULT_DIR:?OMNISTORE_TEST_RESULT_DIR is required}"
history_path="$result_dir/history.jsonl"
pool_mode="${OMNISTORE_ROBUSTNESS_POOL_MODE:?pool mode is required}"
case "$pool_mode" in
    mutable) mutation=write; default_interval=10ms ;;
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

mark_phase() {
    local phase=$1
    jq -cn --arg phase "$phase" --arg fault "$fault_kind" --arg target "$fault_service" \
        --arg backend "$backend" --argjson time_ns "$(date +%s%N)" \
        '{phase:$phase, fault:$fault, target:$target, backend:$backend, time_ns:$time_ns}' \
        | tee -a "$result_dir/fault-timeline.jsonl"
}

mkdir -p "$result_dir"
mark_phase baseline
echo "[robustness-$pool_mode] fault=$fault_kind service=$fault_service duration=$workload_duration"
run_client_go workload "-duration=$workload_duration" \
    "-workers=${OMNISTORE_ROBUSTNESS_WORKERS:-4}" \
    "-interval=${OMNISTORE_ROBUSTNESS_INTERVAL:-$default_interval}" \
    "-request-timeout=${OMNISTORE_ROBUSTNESS_REQUEST_TIMEOUT:-2s}" \
    "-max-retries=${OMNISTORE_ROBUSTNESS_MAX_RETRIES:-2}" >"$result_dir/workload.log" 2>&1 &
workload_pid=$!
sleep "$fault_delay"
wait_for_traffic_ready

# A running process is necessary but not sufficient for traffic during faults;
# the durable-history gate above prevents empty/vacuous recovery checks.
if [[ "$backend" == rdma-nvme ]]; then
    guest_restart_during_workload "$fault_kind" "$fault_service"
    mark_phase fault-ended
    wait_for_pool
else
    case "$fault_kind" in
        process-kill) fault_process_restart "$fault_service" SIGKILL ;;
        process-stop) fault_process_restart "$fault_service" SIGTERM ;;
        pause-resume) fault_process_pause "$fault_service" ;;
        network-isolate) fault_network_isolate "$fault_service" "${OMNISTORE_ROBUSTNESS_NETWORK_DURATION:-10}" ;;
        storage-restart) fault_storage_restart "$fault_service" ;;
    esac
    mark_phase fault-ended
    wait_for_osd_ready 1 2 3
    wait_for_active_pg
fi
mark_phase recovered
wait "$workload_pid"
workload_pid=""
verify_fault_traffic "$history_path" "$result_dir/fault-timeline.jsonl" "$mutation" \
    | tee "$result_dir/fault-traffic.json"
run_client_go validate "-request-timeout=${OMNISTORE_ROBUSTNESS_REQUEST_TIMEOUT:-2s}" \
    "-max-retries=${OMNISTORE_ROBUSTNESS_MAX_RETRIES:-2}" | tee "$result_dir/validate.log"
echo "[robustness-$pool_mode] passed; artifacts: $result_dir"
