#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
suite=${SUITE:-all}
backend=${BACKEND:-all}
profile=${PROFILE:-full}
fault=${FAULT:-${OMNISTORE_ROBUSTNESS_FAULT:-}}
nvme_runner=./infrastructure/rdma-nvme/run-native.sh
case "$suite" in all|mutable|immutable) ;; *) echo "invalid robustness SUITE=$suite" >&2; exit 2 ;; esac
case "$backend" in all|tcp-uring|rdma-nvme) ;; *) echo "invalid robustness BACKEND=$backend" >&2; exit 2 ;; esac
case "$profile" in smoke|full|hardware) ;; *) echo "invalid robustness PROFILE=$profile" >&2; exit 2 ;; esac
if [[ "$profile" == hardware && "$backend" == tcp-uring ]]; then
    echo "PROFILE=hardware requires BACKEND=rdma-nvme or all" >&2
    exit 2
fi
if [[ "$profile" == hardware && -n "$fault" && "$fault" != network-isolate ]]; then
    echo "PROFILE=hardware currently supports FAULT=network-isolate or empty FAULT" >&2
    exit 2
fi
case "$fault" in
    ''|replica-smoke|process-kill|process-stop|pause-resume|storage-restart|network-isolate) ;;
    node-launcher|monitor-failover)
        if [[ "$backend" != tcp-uring || "$suite" == immutable ]]; then
            echo "$fault requires BACKEND=tcp-uring and SUITE=mutable or all" >&2; exit 2
        fi ;;
    majority-loss)
        if [[ "$suite" == immutable ]]; then
            echo 'majority-loss requires SUITE=mutable or all' >&2; exit 2
        fi ;;
    rdma-lifecycle)
        if [[ "$backend" != rdma-nvme || "$suite" == immutable ]]; then
            echo 'rdma-lifecycle requires BACKEND=rdma-nvme and SUITE=mutable or all' >&2; exit 2
        fi ;;
    write-interrupt|shared-read-slot-fallback)
        if [[ "$backend" != rdma-nvme || "$suite" == mutable ]]; then
            echo "$fault requires BACKEND=rdma-nvme and SUITE=immutable or all" >&2; exit 2
        fi ;;
    capacity|disk-corruption)
        if [[ "$suite" == mutable ]]; then
            echo "$fault requires SUITE=immutable or all" >&2; exit 2
        fi ;;
    localstore-recovery)
        if [[ "$backend" != tcp-uring || "$suite" == mutable ]]; then
            echo "$fault requires BACKEND=tcp-uring and SUITE=immutable or all" >&2; exit 2
        fi ;;
    *) echo "invalid robustness FAULT=$fault" >&2; exit 2 ;;
esac

root=${OMNISTORE_TEST_RESULTS_DIR:-"$PWD/results"}
mkdir -p "$root"
matrix_dir=$(mktemp -d "$root/robustness-matrix.XXXXXX")
matrix_dir=$(cd "$matrix_dir" && pwd)
export OMNISTORE_TEST_MATRIX_CASES="$matrix_dir/cases.jsonl"
: >"$OMNISTORE_TEST_MATRIX_CASES"
expected="$matrix_dir/expected.jsonl"
: >"$expected"
not_applicable="$matrix_dir/not-applicable.jsonl"
: >"$not_applicable"
hardware_deferred="$matrix_dir/hardware-deferred.jsonl"
: >"$hardware_deferred"
write_matrix_report() {
    local status=$?
    trap - EXIT
    if ! jq -s --arg commit "$(git rev-parse HEAD)" --arg backend "$backend" \
        --arg suite "$suite" --arg profile "$profile" --arg fault "$fault" --arg seed "${SEED:-1}" \
        --slurpfile expected "$expected" --slurpfile not_applicable "$not_applicable" \
        --slurpfile hardware_deferred "$hardware_deferred" --argjson status "$status" '
        def key: [.backend, .pool, .case];
        . as $cases | (map(.source_fingerprint_start // empty) | unique) as $sources |
        ((map(key) | sort) == ($expected | sort) and ($expected | length) > 0) as $inventory_ok |
        (($sources | length) == 1 and all(.[];
            .commit == $commit and .seed == $seed and
            (.source_fingerprint_start | type == "string" and test("^[0-9a-f]{64}$")) and
            .source_fingerprint_start == .source_fingerprint_end)) as $source_ok |
        ($inventory_ok and $source_ok and $status == 0 and all(.[]; .status == "pass")) as $ok |
        {commit:$commit, backend:$backend, suite:$suite, profile:$profile, fault:$fault, seed:$seed,
         status:(if $ok then "PASS"
            elif $inventory_ok and $source_ok and
                all(.[]; .status == "blocked" or .status == "pass") and any(.[]; .status == "blocked")
                then "BLOCKED" else "FAIL" end),
         planned:($expected | length), recorded:length, source_fingerprints:$sources,
         not_applicable:$not_applicable,
         hardware_deferred:$hardware_deferred,
         failures:([if $inventory_ok | not then "Missing, unexpected, or duplicate case results" else empty end,
                    if $source_ok | not then "Missing or inconsistent source, commit, or seed evidence" else empty end]),
         counts:(reduce .[] as $case ({}; .[$case.status|ascii_upcase] += 1)), cases:$cases}' \
        "$OMNISTORE_TEST_MATRIX_CASES" >"$matrix_dir/matrix.json"; then
        printf '[robustness] could not generate matrix report: %s\n' "$matrix_dir" >&2
        exit 1
    fi
    echo "[robustness] matrix report: $matrix_dir/matrix.json"
    if (( status == 0 )) && ! jq -e '.status == "PASS"' "$matrix_dir/matrix.json" >/dev/null; then status=1; fi
    exit "$status"
}
trap write_matrix_report EXIT
failures=()
blocked=()
expect() {
    jq -cn --arg backend "$1" --arg pool "$2" --arg name "$3" \
        '[$backend, $pool, $name]' >>"$expected"
}
record_not_applicable() {
    local case_backend=$1 name=$2 reason=$3
    [[ -z "$fault" && "$profile" == full ]] || return 0
    jq -cn --arg backend "$case_backend" --arg pool "$pool" --arg name "$name" --arg reason "$reason" \
        '{backend:$backend, pool:$pool, case:$name, status:"NOT_APPLICABLE", reason:$reason}' \
        >>"$not_applicable"
}
record_hardware_deferred() {
    local case_backend=$1 name=$2 reason=$3
    [[ -z "$fault" && "$profile" == full ]] || return 0
    jq -cn --arg backend "$case_backend" --arg pool "$pool" --arg name "$name" --arg reason "$reason" \
        '{backend:$backend, pool:$pool, case:$name, status:"HARDWARE_DEFERRED", reason:$reason}' \
        >>"$hardware_deferred"
}
run() {
    local label=$1 rc=0
    shift
    echo "[robustness] $label"
    local case_backend=${label%%/*} case_name=${label##*/}
    expect "$case_backend" "$pool" "$case_name"
    bash ./lib/run-case.sh robustness "$case_backend" "$pool" "$case_name" "$@" || rc=$?
    case "$rc" in
        0) ;;
        78) blocked+=("$label") ;;
        *) failures+=("$label") ;;
    esac
}
rdma_network_isolation() {
    run "rdma-nvme/$pool/network-isolate" bash -c '
        echo "BLOCKED: isolated RDMA peers and an independently verified data-path partition are required; co-located RXE is not isolated by the TCP or UDP filter"
        exit 78'
}
run_control_cases() {
    local scenario
    for scenario in "$@"; do
        expect tcp-uring mutable "$scenario"
    done
    OMNISTORE_CONTROL_CASES="$*" make --no-print-directory robustness-control-cases
}
if [[ "$fault" == node-launcher || "$fault" == monitor-failover ]]; then
    run_control_cases "$fault"
    exit 0
fi
for pool in mutable immutable; do
    [[ "$suite" == all || "$suite" == "$pool" ]] || continue
    if [[ "$backend" != rdma-nvme && "$profile" != hardware ]]; then
        if [[ "$pool" == mutable ]]; then
            record_not_applicable tcp-uring rdma-lifecycle 'requires RDMA transport'
        else
            record_not_applicable tcp-uring majority-loss 'Immutable 3/3 uses all-replica ACK, not Raft majority; single-replica loss is tested'
            record_not_applicable tcp-uring write-interrupt 'requires interruption of a native RDMA write slot'
            record_not_applicable tcp-uring shared-read-slot-fallback 'requires native RDMA shared read slots'
        fi
        if [[ -z "$fault" || "$fault" == replica-smoke ]]; then
            run "tcp-uring/$pool/replica-smoke" ./robustness/replica-smoke.sh "$pool"
        fi
        if [[ "$fault" == majority-loss ]]; then
            if [[ "$pool" == mutable ]]; then
                run tcp-uring/mutable/majority-loss env OMNISTORE_TEST_MUTABLE_MAJORITY_LOSS=1 ./robustness/replica-smoke.sh mutable
            fi
        elif [[ "$fault" == capacity ]]; then
            if [[ "$pool" == immutable ]]; then run tcp-uring/immutable/capacity ./robustness/immutable/capacity.sh; fi
        elif [[ "$fault" == disk-corruption ]]; then
            if [[ "$pool" == immutable ]]; then run tcp-uring/immutable/disk-corruption env OMNISTORE_TEST_REPLICA_CORRUPTION=1 ./robustness/replica-smoke.sh immutable; fi
        elif [[ "$fault" == localstore-recovery ]]; then
            if [[ "$pool" == immutable ]]; then run tcp-uring/immutable/localstore-recovery bash ./robustness/fault/localstore-recovery.sh; fi
        elif [[ -n "$fault" && "$fault" != replica-smoke ]]; then
            run "tcp-uring/$pool/$fault" env OMNISTORE_ROBUSTNESS_FAULT="$fault" ./robustness/run.sh "$pool"
        elif [[ -z "$fault" && "$profile" == full ]]; then
            for scenario in process-kill process-stop pause-resume network-isolate; do
                run "tcp-uring/$pool/$scenario" env OMNISTORE_ROBUSTNESS_FAULT="$scenario" ./robustness/run.sh "$pool"
            done
            if [[ "$pool" == immutable ]]; then
                run tcp-uring/immutable/capacity ./robustness/immutable/capacity.sh
                run tcp-uring/immutable/disk-corruption env OMNISTORE_TEST_REPLICA_CORRUPTION=1 ./robustness/replica-smoke.sh immutable
                run tcp-uring/immutable/localstore-recovery bash ./robustness/fault/localstore-recovery.sh
            else
                run tcp-uring/mutable/majority-loss env OMNISTORE_TEST_MUTABLE_MAJORITY_LOSS=1 ./robustness/replica-smoke.sh mutable
            fi
        fi
    fi
    if [[ "$backend" != tcp-uring ]]; then
        if [[ "$pool" == mutable ]]; then
            record_not_applicable rdma-nvme shared-read-slot-fallback 'exercises the Immutable native read path'
        else
            record_not_applicable rdma-nvme majority-loss 'Immutable 3/3 uses all-replica ACK, not Raft majority; single-replica loss is tested'
        fi
        if [[ "$profile" == hardware ]]; then
            rdma_network_isolation
            continue
        fi
        if [[ -z "$fault" || "$fault" == replica-smoke ]]; then
            run "rdma-nvme/$pool/replica-smoke" bash "$nvme_runner" "$pool" replica-smoke
        fi
        if [[ "$fault" == rdma-lifecycle ]]; then
            if [[ "$pool" == mutable ]]; then run rdma-nvme/rdma-lifecycle bash "$nvme_runner" mutable rdma-lifecycle; fi
        elif [[ "$fault" == majority-loss ]]; then
            if [[ "$pool" == mutable ]]; then run rdma-nvme/majority-loss bash "$nvme_runner" mutable majority-loss; fi
        elif [[ "$fault" == write-interrupt || "$fault" == shared-read-slot-fallback ]]; then
            if [[ "$pool" == immutable ]]; then run "rdma-nvme/immutable/$fault" bash "$nvme_runner" immutable "$fault"; fi
        elif [[ "$fault" == capacity ]]; then
            if [[ "$pool" == immutable ]]; then run rdma-nvme/immutable/capacity bash "$nvme_runner" immutable capacity; fi
        elif [[ "$fault" == disk-corruption ]]; then
            if [[ "$pool" == immutable ]]; then run rdma-nvme/immutable/disk-corruption bash "$nvme_runner" immutable disk-corruption; fi
        elif [[ "$fault" == network-isolate ]]; then
            rdma_network_isolation
        elif [[ -n "$fault" && "$fault" != replica-smoke ]]; then
            run "rdma-nvme/$pool/$fault" bash "$nvme_runner" "$pool" workload "$fault"
        elif [[ -z "$fault" && "$profile" == full ]]; then
            for scenario in process-kill process-stop pause-resume; do
                run "rdma-nvme/$pool/$scenario" bash "$nvme_runner" "$pool" workload "$scenario"
            done
            record_hardware_deferred rdma-nvme network-isolate 'requires isolated RDMA peers and an independently verified data-path partition; run PROFILE=hardware BACKEND=rdma-nvme on capable hardware'
            if [[ "$pool" == mutable ]]; then run rdma-nvme/rdma-lifecycle bash "$nvme_runner" mutable rdma-lifecycle; fi
            if [[ "$pool" == mutable ]]; then run rdma-nvme/majority-loss bash "$nvme_runner" mutable majority-loss; fi
            if [[ "$pool" == immutable ]]; then
                run rdma-nvme/write-interrupt bash "$nvme_runner" immutable write-interrupt
                run rdma-nvme/immutable/shared-read-slot-fallback bash "$nvme_runner" immutable shared-read-slot-fallback
                run rdma-nvme/immutable/capacity bash "$nvme_runner" immutable capacity
                run rdma-nvme/immutable/disk-corruption bash "$nvme_runner" immutable disk-corruption
            fi
        fi
    fi
done
if [[ -z "$fault" && "$profile" == full && "$backend" != rdma-nvme && "$suite" != immutable ]]; then
    run_control_cases node-launcher monitor-failover || failures+=(tcp-uring/control-cases)
fi
if (( ${#failures[@]} )); then
    printf '[robustness] failed: %s\n' "${failures[@]}" >&2
fi
if (( ${#blocked[@]} )); then
    printf '[robustness] blocked: %s\n' "${blocked[@]}" >&2
fi
if (( ${#failures[@]} + ${#blocked[@]} )); then exit 1; fi
