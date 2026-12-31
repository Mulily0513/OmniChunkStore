#!/usr/bin/env bash
set -euo pipefail

suite=${1:?suite required}
backend=${2:?backend required}
pool=${3:?pool required}
test_case=${4:?case required}
shift 4
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
source_fingerprint() (
    cd "$repo"
    {
        git rev-parse HEAD || exit
        git diff --no-ext-diff --binary HEAD || exit
        git ls-files -z --others --exclude-standard -- .github cmd deploy proto sdk src tests |
            xargs -0 -r sha256sum -- || exit
    } | sha256sum | cut -d ' ' -f 1
)
results=${OMNISTORE_TEST_RESULTS_DIR:-$repo/tests/results}
mkdir -p "$results"
result_dir=$(mktemp -d "$results/$suite-$backend-$pool-$test_case.XXXXXX")
started=$(date +%s)
sha=$(git -C "$repo" rev-parse HEAD)
source_before=null source_after=null
if [[ "$suite" == robustness ]]; then source_before=$(source_fingerprint); fi
exit_code=0
"$@" 2>&1 | tee "$result_dir/case.log" || exit_code=$?
if [[ "$suite" == robustness ]]; then source_after=$(source_fingerprint); fi
finished=$(date +%s)
transport=unverified
storage=unverified
case "$backend" in
    tcp-uring)
        if [[ "$test_case" == monitor-failover ]] && grep -q '^CONFIG_MONITOR_REJOIN_PASS ' "$result_dir/case.log"; then
            transport=tcp-grpc storage=etcd
        elif [[ "$suite" == robustness && "$test_case" == node-launcher ]] && grep -Fxq NODE_LAUNCHER_TEST_PASS "$result_dir/case.log"; then
            transport=tcp storage=uring
        elif [[ "$suite" == robustness && "$test_case" == localstore-recovery ]] &&
             grep -Fxq '[localstore] LogStore fault injection and KV checkpoint restart passed' "$result_dir/case.log" &&
             grep -Fxq '[localstore] Immutable Write Once and placement migration crash recovery through target repair passed' "$result_dir/case.log"; then
            transport=not_applicable storage=uring
        elif grep -Fq 'data transport=tcp; persisted SPDK bdev type=uring on all OSDs' "$result_dir/case.log"; then
            transport=tcp storage=uring
        fi ;;
    rdma-nvme)
        if grep -Fxq OMNISTORE_RDMA_NVME_GUEST_PASS "$result_dir/case.log"; then
            transport=rdma storage=nvme
        fi ;;
esac
failure_reason=""
failure_kind=""
if [[ "$suite" == robustness && "$exit_code" == 0 && "$source_before" != "$source_after" ]]; then
    exit_code=1
    failure_kind=infrastructure
    failure_reason="Source changed during the case; results are not reproducible"
    echo "[$suite] $failure_reason" | tee -a "$result_dir/case.log" >&2
elif [[ "$suite" == robustness && "$exit_code" == 0 && "$transport" == unverified ]]; then
    exit_code=1
    failure_kind=missing_evidence
    failure_reason="Missing execution evidence for $backend/$test_case"
    echo "[$suite] $failure_reason" | tee -a "$result_dir/case.log" >&2
elif [[ "$exit_code" != 0 ]] && grep -qE '^\[test\] aborting: only [0-9]+ GiB free; minimum is [0-9]+ GiB$' "$result_dir/case.log"; then
    failure_kind=infrastructure
    failure_reason=$(grep -m1 -E '^\[test\] aborting: only [0-9]+ GiB free; minimum is [0-9]+ GiB$' "$result_dir/case.log")
elif [[ "$suite" == robustness && "$exit_code" != 0 ]] &&
     reason=$(grep -m1 -E '^(ROBUSTNESS_CONTROL_BUILD_FAILED: |([Ee][Rr][Rr][Oo][Rr]: )?([Cc]annot connect to the Docker daemon|[Ff]ailed to connect to the [Dd]ocker API))' "$result_dir/case.log"); then
    failure_kind=infrastructure
    failure_reason=$reason
elif [[ "$suite" == robustness && "$backend" == rdma-nvme && "$exit_code" == 124 ]] &&
     grep -qxF '[rdma-nvme] guest deadline expired while installing dependencies' "$result_dir/case.log"; then
    failure_kind=infrastructure
    failure_reason='RDMA guest deadline expired during dependency installation; see guest-results.log'
elif [[ "$suite" == robustness && "$exit_code" != 0 ]]; then
    phase=$(sed -nE 's/^ROBUSTNESS_WORKLOAD_FAILURE (cluster_setup|baseline_validation|workload_not_effective|fault_injection_or_removal|recovery|validation|workload_execution)\r?$/\1/p' "$result_dir/case.log" | head -n 1)
    if [[ -n "$phase" ]]; then
        failure_kind=$phase
        if [[ "$phase" == cluster_setup ]]; then failure_kind=infrastructure; fi
        failure_reason="Workload failed in $phase (exit $exit_code); see case.log and test diagnostics"
    fi
fi
fault=none
seed="" replay=""
if [[ "$suite" == robustness ]]; then
    fault=$test_case seed=${SEED:-1}
    printf -v replay 'make robustness BACKEND=%q SUITE=%q PROFILE=%q FAULT=%q SEED=%q' \
        "$backend" "$pool" "${PROFILE:-full}" "$fault" "$seed"
fi
blocked_reason=""
skip_reason=""
if [[ "$suite" == robustness && "$exit_code" == 78 ]]; then
    blocked_reason=$(sed -n 's/^BLOCKED: //p' "$result_dir/case.log" | head -n 1)
fi
if [[ "$suite" == robustness && "$exit_code" == 77 ]]; then
    skip_reason=$(sed -n 's/^SKIP: //p' "$result_dir/case.log" | head -n 1)
fi
jq -n --arg sha "$sha" --arg suite "$suite" --arg backend "$backend" \
    --arg pool "$pool" --arg case "$test_case" --arg fault "$fault" \
    --arg seed "$seed" --arg replay "$replay" \
    --arg blocked "$blocked_reason" \
    --arg skipped "$skip_reason" \
    --arg failure "$failure_reason" \
    --arg failure_kind "$failure_kind" \
    --arg source_before "$source_before" --arg source_after "$source_after" \
    --arg transport "$transport" --arg storage "$storage" \
    --argjson start "$started" --argjson end "$finished" --argjson code "$exit_code" '
    {commit:$sha, suite:$suite, backend:$backend, pool:$pool, case:$case, fault:$fault,
     seed:(if $seed == "" then null else $seed end),
     replay_command:(if $replay == "" then null else $replay end),
     source_fingerprint_start:(if $source_before == "null" then null else $source_before end),
     source_fingerprint_end:(if $source_after == "null" then null else $source_after end),
     started_at:$start, finished_at:$end, duration_seconds:($end-$start), exit_code:$code,
     actual_transport:$transport, actual_storage_backend:$storage,
     status:(if $code == 0 then "pass" elif $blocked != "" then "blocked"
        elif $skipped != "" then "skip" else "fail" end),
     failure_kind:(if $code == 0 then null elif $blocked != "" then "environment_capability"
        elif $skipped != "" then "required_case_skipped"
        elif $failure_kind != "" then $failure_kind
        else "unclassified" end),
     failure_reason:(if $code == 0 then null elif $blocked != "" then $blocked
        elif $skipped != "" then $skipped
        elif $failure != "" then $failure
        else "Exit \($code); see case.log and test diagnostics" end)}
' >"$result_dir/case.json"
if [[ "$suite" == robustness && -n ${OMNISTORE_TEST_MATRIX_CASES:-} ]]; then
    jq -c --arg path "$result_dir/case.json" '. + {report_path:$path}' "$result_dir/case.json" \
        >>"$OMNISTORE_TEST_MATRIX_CASES"
fi
echo "[$suite] case report: $result_dir/case.json"
exit "$exit_code"
