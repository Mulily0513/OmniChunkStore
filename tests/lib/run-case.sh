#!/usr/bin/env bash
set -euo pipefail

suite=${1:?suite required}
backend=${2:?backend required}
pool=${3:?pool required}
test_case=${4:?case required}
shift 4
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
results=${OMNISTORE_TEST_RESULTS_DIR:-$repo/tests/results}
mkdir -p "$results"
result_dir=$(mktemp -d "$results/$suite-$backend-$pool-$test_case.XXXXXX")
started=$(date +%s)
sha=$(git -C "$repo" rev-parse HEAD)
exit_code=0
"$@" 2>&1 | tee "$result_dir/case.log" || exit_code=$?
finished=$(date +%s)
transport=unverified
storage=unverified
case "$backend" in
    tcp-uring)
        if [[ "$test_case" == monitor-failover ]] && grep -q '^CONFIG_MONITOR_REJOIN_PASS ' "$result_dir/case.log"; then
            transport=tcp-grpc storage=etcd
        elif grep -Fq 'data transport=tcp; persisted SPDK bdev type=uring on all OSDs' "$result_dir/case.log"; then
            transport=tcp storage=uring
        fi ;;
    rdma-nvme)
        if grep -Fxq OMNISTORE_RDMA_NVME_GUEST_PASS "$result_dir/case.log"; then
            transport=rdma storage=nvme
        fi ;;
esac
fault=none
if [[ "$suite" == robustness ]]; then fault=$test_case; fi
jq -n --arg sha "$sha" --arg suite "$suite" --arg backend "$backend" \
    --arg pool "$pool" --arg case "$test_case" --arg fault "$fault" \
    --arg transport "$transport" --arg storage "$storage" \
    --argjson start "$started" --argjson end "$finished" --argjson code "$exit_code" '
    {commit:$sha, suite:$suite, backend:$backend, pool:$pool, case:$case, fault:$fault,
     started_at:$start, finished_at:$end, duration_seconds:($end-$start), exit_code:$code,
     actual_transport:$transport, actual_storage_backend:$storage,
     status:(if $code == 0 then "pass" else "fail" end),
     failure_reason:(if $code == 0 then null else "Exit \($code); see case.log and test diagnostics" end)}
' >"$result_dir/case.json"
echo "[$suite] case report: $result_dir/case.json"
exit "$exit_code"
