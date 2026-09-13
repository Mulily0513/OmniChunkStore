#!/usr/bin/env bash
set -Eeuo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../.." && pwd)"
result_dir="${OMNISTORE_TEST_RESULT_DIR:?OMNISTORE_TEST_RESULT_DIR is required}"
history_path="$result_dir/history.jsonl"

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
source "$script_dir/report/report.sh"
source "$repo_root/tests/lib/readiness.sh"

client_service="${OMNISTORE_ROBUSTNESS_CLIENT_SERVICE:-omnistore-client}"
fault_kind="${OMNISTORE_ROBUSTNESS_FAULT:-process-kill}"
fault_service="${OMNISTORE_ROBUSTNESS_FAULT_SERVICE:-omnistore-osd-1}"
workload_duration="${OMNISTORE_ROBUSTNESS_WORKLOAD_DURATION:-90s}"
fault_delay="${OMNISTORE_ROBUSTNESS_FAULT_DELAY:-5}"
traffic_ready_timeout="${OMNISTORE_ROBUSTNESS_TRAFFIC_READY_TIMEOUT:-60}"

run_client_go() {
    local mode="$1"
    shift
    "${compose[@]}" run --rm --no-deps --entrypoint bash "$client_service" -lc \
        "cd /workspace/OmniChunkStore/tests/robustness && go run ./traffic -mode=${mode} -history=/workspace/OmniChunkStore/tests/results/$(basename "$result_dir")/history.jsonl $*"
}

wait_for_traffic_ready() {
    local timeout="${traffic_ready_timeout}"
    local attempt

    # A fault test must have a durable baseline.  Without this gate a freshly
    # started cluster can be killed during its first leader transition and the
    # run would only prove that failed writes are recorded, not that an
    # acknowledged write survives recovery.
    for attempt in $(seq 1 "$timeout"); do
        if [[ -s "$history_path" ]] &&
            rg -q '"type":"write".*"status":"success"' "$history_path"; then
            echo "[robustness] traffic is ready: at least one write was acknowledged"
            return 0
        fi
        if ! kill -0 "$workload_pid" 2>/dev/null; then
            echo "[robustness] workload exited before producing a successful write" >&2
            return 1
        fi
        if (( attempt == 1 || attempt % 10 == 0 )); then
            echo "[robustness] waiting for an acknowledged write (${attempt}/${timeout})" >&2
        fi
        sleep 1
    done
    echo "[robustness] no acknowledged write within ${timeout}s; refusing to inject a fault" >&2
    return 1
}

mkdir -p "$result_dir"
echo "[robustness] fault=${fault_kind} service=${fault_service} duration=${workload_duration}"

run_client_go workload -duration="$workload_duration" -workers="${OMNISTORE_ROBUSTNESS_WORKERS:-4}" \
    -request-timeout="${OMNISTORE_ROBUSTNESS_REQUEST_TIMEOUT:-2s}" \
    -max-retries="${OMNISTORE_ROBUSTNESS_MAX_RETRIES:-2}" >"$result_dir/workload.log" 2>&1 &
workload_pid=$!
sleep "$fault_delay"
if ! wait_for_traffic_ready; then
    kill "$workload_pid" 2>/dev/null || true
    wait "$workload_pid" 2>/dev/null || true
    exit 1
fi

case "$fault_kind" in
    process-kill) fault_process_restart "$fault_service" SIGKILL ;;
    process-stop) fault_process_restart "$fault_service" SIGTERM ;;
    network-isolate) fault_network_isolate "$fault_service" "${OMNISTORE_ROBUSTNESS_NETWORK_DURATION:-10}" ;;
    storage-restart) fault_storage_restart "$fault_service" ;;
    *) echo "[robustness] unknown fault kind: $fault_kind" >&2; kill "$workload_pid" || true; exit 1 ;;
esac

# A replicated PG may remain active while the failed OSD is still down, and a
# Monitor may briefly expose the old PG map while the OSD is booting. First
# wait for the failed node to re-register, then require every PG to remain
# active for the stability window before validating acknowledged writes.
wait_for_osd_ready 1 2 3
wait_for_active_pg
wait "$workload_pid"
run_client_go validate -request-timeout="${OMNISTORE_ROBUSTNESS_REQUEST_TIMEOUT:-2s}" \
    -max-retries="${OMNISTORE_ROBUSTNESS_MAX_RETRIES:-2}" | tee "$result_dir/validate.log"
write_robustness_summary "$history_path" "$result_dir/summary.txt"
echo "[robustness] passed; artifacts: $result_dir"
