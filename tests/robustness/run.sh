#!/usr/bin/env bash
set -Eeuo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../.." && pwd)"

pool_mode="${1:-all}"
if (( $# > 0 )); then shift; fi
case "$pool_mode" in
    all)
        # Each child completes its orchestrator EXIT cleanup before the next
        # fresh project starts. Even make -j cannot parallelize this dispatch.
        "$script_dir/run.sh" mutable "$@"
        exec "$script_dir/run.sh" immutable "$@"
        ;;
    mutable) default_disk_size=12G ;;
    immutable) default_disk_size=4G ;;
    *) echo "usage: $0 [mutable|immutable|all]" >&2; exit 2 ;;
esac

export OMNISTORE_ROBUSTNESS_POOL_MODE="$pool_mode"
export OMNISTORE_TEST_POOL_MODE="$pool_mode"
export OMNISTORE_TEST_OSD_REQUIRE_TCP=1
if [[ "$pool_mode" == mutable ]]; then
    export OMNISTORE_TEST_RAFT_DEFAULT_TIMERS=1
    if [[ "${OMNISTORE_TEST_BUILD:-auto}" == auto && ! -x "$repo_root/build/tests/mutable_replica_check" ]]; then
        export OMNISTORE_TEST_BUILD=1
    fi
fi
export OMNISTORE_TEST_SUITE="robustness-$pool_mode"
export OMNISTORE_TEST_EXECUTE_SCRIPT="$script_dir/execute.sh"
export OMNISTORE_TEST_PG_COUNT="${OMNISTORE_ROBUSTNESS_PG_COUNT:-8}"
export OMNISTORE_TEST_PG_SIZE="${OMNISTORE_ROBUSTNESS_PG_SIZE:-3}"
# Mutable needs Raft log headroom; Immutable has no Raft data log.
export OMNISTORE_TEST_OSD_DISK_SIZE="${OMNISTORE_ROBUSTNESS_OSD_DISK_SIZE:-$default_disk_size}"
export OMNISTORE_TEST_PG_TIMEOUT_SEC="${OMNISTORE_ROBUSTNESS_PG_TIMEOUT_SEC:-600}"
export OMNISTORE_TEST_PG_SETTLE_SEC="${OMNISTORE_ROBUSTNESS_PG_SETTLE_SEC:-30}"
exec "$repo_root/tests/lib/orchestrate.sh" "$@"
