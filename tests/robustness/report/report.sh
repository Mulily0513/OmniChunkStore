#!/usr/bin/env bash
set -Eeuo pipefail

write_robustness_summary() {
    local history="$1"
    local output="$2"
    local pool_mode="${3:-mutable}"
    local exit_code="${4:-0}"
    local writes_success=0
    local writes_error=0
    local reads_success=0
    local reads_error=0

    if [[ -f "$history" ]]; then
        writes_success="$(grep -c '"type":"write".*"status":"success"' "$history" || true)"
        writes_error="$(grep -Ec '"type":"write".*"status":"(unknown|rejected|mismatch)"' "$history" || true)"
        reads_success="$(grep -c '"type":"read".*"status":"success"' "$history" || true)"
        reads_error="$(grep -Ec '"type":"read".*"status":"(unknown|rejected|mismatch)"' "$history" || true)"
    fi
    {
        echo "pool_mode=$pool_mode"
        echo "exit_code=$exit_code"
        echo "writes_success=${writes_success}"
        echo "writes_error=${writes_error}"
        echo "reads_success=${reads_success}"
        echo "reads_error=${reads_error}"
        if [[ "$pool_mode" == immutable ]]; then
            local kind status count
            for kind in put read delete stat-deleted; do
                for status in success unknown rejected mismatch; do
                    count="$(grep -c "\"type\":\"$kind\".*\"status\":\"$status\"" "$history" || true)"
                    echo "${kind}_${status}=$count"
                done
            done
            local delete_history="$(dirname "$history")/delete-history.jsonl"
            if [[ -f "$delete_history" ]]; then
                for kind in delete stat-deleted; do
                    for status in success unknown rejected mismatch; do
                        count="$(grep -c "\"type\":\"$kind\".*\"status\":\"$status\"" "$delete_history" || true)"
                        echo "delete_worker_${kind}_${status}=$count"
                    done
                done
            fi
        fi
    } >"$output"
}
