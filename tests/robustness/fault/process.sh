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
