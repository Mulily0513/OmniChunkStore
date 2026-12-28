#!/usr/bin/env bash
set -Eeuo pipefail

fault_process_restart() {
    local service="${1:-omnistore-osd-1}"
    local signal="${2:-SIGKILL}"
    local container exit_code
    container=$("${compose[@]}" ps -q "$service")
    [[ -n "$container" ]]
    echo "[robustness] ${signal} ${service} and restart it with the same data volume"
    docker kill -s "$signal" "$container"
    exit_code=$(timeout 30s docker wait "$container") || {
        echo "[robustness] $service did not exit after $signal" >&2
        return 1
    }
    case "$signal:$exit_code" in
        SIGKILL:137|SIGTERM:0|SIGTERM:143) ;;
        *) echo "[robustness] $service exited with $exit_code after $signal" >&2; return 1 ;;
    esac
    echo "[robustness] $service exited with $exit_code after $signal"
    mark_phase fault-active
    sleep "${OMNISTORE_ROBUSTNESS_PROCESS_DOWN_SEC:-3}"
    mark_phase restart-started
    docker start "$container"
}

fault_process_pause() (
    local service=$1 container
    container=$("${compose[@]}" ps -q "$service")
    [[ -n "$container" ]]
    docker pause "$container"
    trap 'docker unpause "$container" >/dev/null 2>&1 || true' EXIT
    [[ "$(docker inspect --format '{{.State.Paused}}' "$container")" == true ]]
    mark_phase fault-active
    sleep "${OMNISTORE_ROBUSTNESS_PROCESS_DOWN_SEC:-3}"
    mark_phase restart-started
    docker unpause "$container"
    [[ "$(docker inspect --format '{{.State.Paused}}' "$container")" == false ]]
)
