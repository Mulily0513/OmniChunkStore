#!/usr/bin/env bash
set -Eeuo pipefail

fault_process_restart() {
    local service="${1:-omnistore-osd-1}"
    local signal="${2:-SIGKILL}"
    echo "[robustness] ${signal} ${service} and restart it with the same data volume"
    "${compose[@]}" kill -s "$signal" "$service"
    local running
    running=$("${compose[@]}" ps -q --status running "$service")
    [[ -z "$running" ]]
    mark_phase fault-active
    sleep "${OMNISTORE_ROBUSTNESS_PROCESS_DOWN_SEC:-3}"
    mark_phase restart-started
    "${compose[@]}" up -d "$service"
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
