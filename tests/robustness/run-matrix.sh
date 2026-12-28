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
case "$profile" in smoke|full) ;; *) echo "invalid robustness PROFILE=$profile" >&2; exit 2 ;; esac
case "$fault" in
    ''|replica-smoke|process-kill|process-stop|pause-resume|storage-restart) ;;
    majority-loss)
        if [[ "$suite" == immutable ]]; then
            echo 'majority-loss requires SUITE=mutable or all' >&2; exit 2
        fi ;;
    rdma-lifecycle)
        if [[ "$backend" != rdma-nvme || "$suite" == immutable ]]; then
            echo 'rdma-lifecycle requires BACKEND=rdma-nvme and SUITE=mutable or all' >&2; exit 2
        fi ;;
    write-interrupt)
        if [[ "$backend" != rdma-nvme || "$suite" == mutable ]]; then
            echo 'write-interrupt requires BACKEND=rdma-nvme and SUITE=immutable or all' >&2; exit 2
        fi ;;
    network-isolate)
        [[ "$backend" == tcp-uring ]] || { echo 'network-isolate requires BACKEND=tcp-uring' >&2; exit 2; } ;;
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

failures=()
run() {
    local label=$1
    shift
    echo "[robustness] $label"
    local case_backend=${label%%/*} case_name=${label##*/}
    bash ./lib/run-case.sh robustness "$case_backend" "$pool" "$case_name" "$@" || failures+=("$label")
}
for pool in mutable immutable; do
    [[ "$suite" == all || "$suite" == "$pool" ]] || continue
    if [[ "$backend" != rdma-nvme ]]; then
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
        if [[ -z "$fault" || "$fault" == replica-smoke ]]; then
            run "rdma-nvme/$pool/replica-smoke" bash "$nvme_runner" "$pool" replica-smoke
        fi
        if [[ "$fault" == rdma-lifecycle ]]; then
            if [[ "$pool" == mutable ]]; then run rdma-nvme/rdma-lifecycle bash "$nvme_runner" mutable rdma-lifecycle; fi
        elif [[ "$fault" == majority-loss ]]; then
            if [[ "$pool" == mutable ]]; then run rdma-nvme/majority-loss bash "$nvme_runner" mutable majority-loss; fi
        elif [[ "$fault" == write-interrupt ]]; then
            if [[ "$pool" == immutable ]]; then run rdma-nvme/write-interrupt bash "$nvme_runner" immutable write-interrupt; fi
        elif [[ "$fault" == capacity ]]; then
            if [[ "$pool" == immutable ]]; then run rdma-nvme/immutable/capacity bash "$nvme_runner" immutable capacity; fi
        elif [[ "$fault" == disk-corruption ]]; then
            if [[ "$pool" == immutable ]]; then run rdma-nvme/immutable/disk-corruption bash "$nvme_runner" immutable disk-corruption; fi
        elif [[ -n "$fault" && "$fault" != replica-smoke ]]; then
            run "rdma-nvme/$pool/$fault" bash "$nvme_runner" "$pool" workload "$fault"
        elif [[ -z "$fault" && "$profile" == full ]]; then
            for scenario in process-kill process-stop pause-resume; do
                run "rdma-nvme/$pool/$scenario" bash "$nvme_runner" "$pool" workload "$scenario"
            done
            if [[ "$pool" == mutable ]]; then run rdma-nvme/rdma-lifecycle bash "$nvme_runner" mutable rdma-lifecycle; fi
            if [[ "$pool" == mutable ]]; then run rdma-nvme/majority-loss bash "$nvme_runner" mutable majority-loss; fi
            if [[ "$pool" == immutable ]]; then
                run rdma-nvme/write-interrupt bash "$nvme_runner" immutable write-interrupt
                run rdma-nvme/immutable/capacity bash "$nvme_runner" immutable capacity
                run rdma-nvme/immutable/disk-corruption bash "$nvme_runner" immutable disk-corruption
            fi
        fi
    fi
done
if (( ${#failures[@]} )); then
    printf '[robustness] failed: %s\n' "${failures[@]}" >&2
    exit 1
fi
