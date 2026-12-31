#!/usr/bin/env bash
set -Eeuo pipefail

wait_for_fault_process_exit() {
    local service=$1 signal=$2 container=$3 exit_code
    exit_code=$(timeout 30s docker wait "$container") || {
        echo "[robustness] $service did not exit after $signal" >&2
        return 1
    }
    case "$signal:$exit_code" in
        SIGKILL:137|SIGTERM:0|SIGTERM:143) ;;
        *) echo "[robustness] $service exited with $exit_code after $signal" >&2; return 1 ;;
    esac
    printf '%s\n' "$exit_code"
}

fault_process_restart() {
    local service="${1:-omnistore-osd-1}"
    local signal="${2:-SIGKILL}"
    local container exit_code
    container=$("${compose[@]}" ps -q "$service")
    [[ -n "$container" ]]
    echo "[robustness] ${signal} ${service} and restart it with the same data volume"
    docker kill -s "$signal" "$container"
    exit_code=$(wait_for_fault_process_exit "$service" "$signal" "$container")
    echo "[robustness] $service exited with $exit_code after $signal"
    mark_phase fault-active "docker wait confirmed exit $exit_code after $signal"
    sleep "${OMNISTORE_ROBUSTNESS_PROCESS_DOWN_SEC:-3}"
    if ! wait_for_fault_mutation_samples; then
        failure_phase=workload_not_effective
        docker start "$container"
        return 1
    fi
    mark_phase restart-started
    docker start "$container"
    [[ "$(docker inspect --format '{{.State.Running}}' "$container")" == true ]]
}

fault_process_pause() (
    local service=$1 container
    container=$("${compose[@]}" ps -q "$service")
    [[ -n "$container" ]]
    docker pause "$container"
    trap 'docker unpause "$container" >/dev/null 2>&1 || true' EXIT
    [[ "$(docker inspect --format '{{.State.Paused}}' "$container")" == true ]]
    mark_phase fault-active "docker inspect confirmed paused=true"
    sleep "${OMNISTORE_ROBUSTNESS_PROCESS_DOWN_SEC:-3}"
    wait_for_fault_mutation_samples
    mark_phase restart-started
    docker unpause "$container"
    [[ "$(docker inspect --format '{{.State.Paused}}' "$container")" == false ]]
)
