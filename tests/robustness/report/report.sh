#!/usr/bin/env bash
set -Eeuo pipefail

write_robustness_summary() {
    local history="$1"
    local output="$2"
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
        echo "writes_success=${writes_success}"
        echo "writes_error=${writes_error}"
        echo "reads_success=${reads_success}"
        echo "reads_error=${reads_error}"
    } >"$output"
}
