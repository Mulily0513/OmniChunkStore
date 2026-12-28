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
        writes_error="$(grep -c '"type":"write".*"status":"error"' "$history" || true)"
        reads_success="$(grep -c '"type":"read".*"status":"success"' "$history" || true)"
        reads_error="$(grep -c '"type":"read".*"status":"error"' "$history" || true)"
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
            for kind in put read delete put-conflict put-deleted stat-deleted; do
                for status in success unknown conflict deleted not-found mismatch; do
                    count="$(grep -c "\"type\":\"$kind\".*\"status\":\"$status\"" "$history" || true)"
                    echo "${kind}_${status}=$count"
                done
            done
        fi
    } >"$output"
}

verify_fault_traffic() {
    local history=$1 timeline=$2 mutation=$3 result
    local annotated="${history%.jsonl}-phases.jsonl"
    jq -c --slurpfile timeline "$timeline" '
        def phase($name): first($timeline[] | select(.phase == $name).time_ns);
        phase("fault-active") as $fault | phase("restart-started") as $restart |
        phase("recovered") as $recovered |
        del(.data) + {fault_phase: (
            if .finished_at < $fault then "baseline"
            elif .started_at < $fault then "overlapping-fault"
            elif .started_at < $restart then "fault-active"
            elif .started_at < $recovered then "recovering"
            else "recovered" end
        )}
    ' "$history" >"$annotated" || return
    result=$(jq -n -e --slurpfile timeline "$timeline" --slurpfile ops "$history" --arg mutation "$mutation" '
        def phase($name): first($timeline[] | select(.phase == $name).time_ns);
        def count(events): [events] | length;
        phase("fault-active") as $fault | phase("restart-started") as $restart |
        phase("fault-ended") as $ended | phase("recovered") as $recovered |
        {
            fault_started_ns: $fault,
            fault_ended_ns: $ended,
            recovered_ns: $recovered,
            before: count($ops[] | select(.finished_at < $fault)),
            during: count($ops[] | select(.started_at >= $fault and .started_at < $restart)),
            after: count($ops[] | select(.started_at >= $recovered)),
            acknowledged_before: count($ops[] | select(.finished_at < $fault and .type == $mutation and .status == "success")),
            acknowledged_after: count($ops[] | select(.started_at >= $recovered and .type == $mutation and .status == "success")),
            successful: count($ops[] | select(.status == "success")),
            unknown: count($ops[] | select(.status == "unknown" or .error_class == "unknown-outcome")),
            client_error: count($ops[] | select(.error_class == "client-error")),
            timeouts: count($ops[] | select(.error_class == "timeout")),
            mismatches: count($ops[] | select(.status == "mismatch" or .error_class == "data-mismatch")),
            recovery_ms: (($recovered - $ended) / 1000000 | floor)
        } | . + {pass: (.acknowledged_before > 0 and .during > 0 and .acknowledged_after > 0 and .mismatches == 0)}
    ') || return
    printf '%s\n' "$result"
    jq -e .pass <<<"$result" >/dev/null
}
