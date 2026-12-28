#!/usr/bin/env bash
set -Eeuo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../.." && pwd)"
if [[ -z "${OMNISTORE_REQUIRED_REPLICA_EXECUTE:-}" ]]; then
    export OMNISTORE_REQUIRED_REPLICA_EXECUTE=1
    export OMNISTORE_TEST_SUITE=immutable-required-replica
    export OMNISTORE_TEST_EXECUTE_SCRIPT="${BASH_SOURCE[0]}"
    export OMNISTORE_TEST_POOL_MODE=immutable OMNISTORE_TEST_PG_COUNT=2 OMNISTORE_TEST_PG_SIZE=3
    exec "$repo_root/tests/lib/orchestrate.sh"
fi

result_dir="${OMNISTORE_TEST_RESULT_DIR:?test orchestrator required}"
compose=(docker compose -p "$OMNISTORE_COMPOSE_PROJECT" -f "$OMNISTORE_COMPOSE_FILE")
if [[ -n "${OMNISTORE_COMPOSE_EXTRA_FILES:-}" ]]; then
    read -r -a extra_files <<<"$OMNISTORE_COMPOSE_EXTRA_FILES"
    for file in "${extra_files[@]}"; do compose+=(-f "$file"); done
fi

run_case() {
    local test_name="$1"
    shift
    local log="$result_dir/$test_name${OMNISTORE_NATIVE_E2E_RESTART:-}.log"
    "${compose[@]}" run --rm -T --no-deps \
        -v "$result_dir:/test-results" \
        -e OMNISTORE_NATIVE_E2E_REFERENCES=/test-results/native-refs.json \
        -e OMNISTORE_NATIVE_E2E_POOL_ID=1 -e OMNISTORE_E2E_DATA_TRANSPORT=tcp \
        "$@" omnistore-build bash -lc \
        'cd /workspace/OmniChunkStore/tests/integration/sdk/go && go test -mod=readonly -v -count=1 -tags=integration -run "^$1$" .' \
        robustness "$test_name" | tee "$log"
    grep -E "^--- PASS: ${test_name} \\(" "$log"
}

run_case TestNativeWriteOnceCluster
echo '[robustness] stop required replica OSD 3: no Put may report success'
"${compose[@]}" kill -s SIGKILL omnistore-osd-3
test "$("${compose[@]}" ps -q --status running omnistore-osd-3)" = ''
run_case TestDockerImmutableUnavailable -e OMNISTORE_IMMUTABLE_UNAVAILABLE_CHECK=1

echo '[robustness] crash remaining OSDs and restart all three with the same volumes'
"${compose[@]}" kill -s SIGKILL omnistore-osd-1 omnistore-osd-2
"${compose[@]}" start omnistore-osd-1 omnistore-osd-2 omnistore-osd-3
source "$repo_root/tests/lib/readiness.sh"
wait_for_osd_ready 1 2 3
wait_for_active_pg
OMNISTORE_NATIVE_E2E_RESTART=1 run_case TestNativeWriteOnceCluster -e OMNISTORE_NATIVE_E2E_RESTART=1
