#!/usr/bin/env bash
set -Eeuo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../.." && pwd)"
pool_mode=${1:-${OMNISTORE_TEST_POOL_MODE:-}}
case "$pool_mode" in
    mutable|immutable) ;;
    *) echo "usage: $0 mutable|immutable" >&2; exit 2 ;;
esac
if [[ -z "${OMNISTORE_REPLICA_SMOKE_EXECUTE:-}" ]]; then
    export OMNISTORE_REPLICA_SMOKE_EXECUTE=1
    export OMNISTORE_TEST_SUITE="robustness-tcp-uring-$pool_mode-smoke"
    export OMNISTORE_TEST_EXECUTE_SCRIPT="${BASH_SOURCE[0]}"
    export OMNISTORE_TEST_POOL_MODE="$pool_mode" OMNISTORE_TEST_PG_COUNT=2 OMNISTORE_TEST_PG_SIZE=3
    export OMNISTORE_TEST_OSD_REQUIRE_TCP=1
    if [[ "$pool_mode" == mutable ]]; then
        export OMNISTORE_TEST_RAFT_DEFAULT_TIMERS=1
    fi
    if [[ "${OMNISTORE_TEST_REPLICA_CORRUPTION:-0}" == 1 ]]; then
        export OMNISTORE_TEST_OSD_DISK_SIZE=1G
    fi
    exec "$repo_root/tests/lib/orchestrate.sh"
fi

result_dir="${OMNISTORE_TEST_RESULT_DIR:?test orchestrator required}"
compose=(docker compose -p "$OMNISTORE_COMPOSE_PROJECT" -f "$OMNISTORE_COMPOSE_FILE")
if [[ -n "${OMNISTORE_COMPOSE_EXTRA_FILES:-}" ]]; then
    read -r -a extra_files <<<"$OMNISTORE_COMPOSE_EXTRA_FILES"
    for file in "${extra_files[@]}"; do compose+=(-f "$file"); done
fi

pool_id=1
monitors=omnistore-monitor-1:3333,omnistore-monitor-2:3333,omnistore-monitor-3:3333
run_case() {
    local test_name="$1"
    local log="$result_dir/$test_name-${2:-${OMNISTORE_NATIVE_E2E_RESTART:-baseline}}.log"
    "${compose[@]}" run --rm -T --no-deps \
        -v "$result_dir:/test-results" \
        -e OMNISTORE_NATIVE_E2E_REFERENCES=/test-results/native-refs.json \
        -e "OMNISTORE_NATIVE_E2E_POOL_ID=$pool_id" -e OMNISTORE_E2E_DATA_TRANSPORT=tcp \
        -e "OMNISTORE_E2E_MONITORS=$monitors" -e OMNISTORE_GO_SDK_E2E=1 -e "OMNISTORE_E2E_POOL_ID=$pool_id" \
        -e "OMNISTORE_NODE_TEST_POOL=$pool_id" -e "OMNISTORE_NODE_TEST_PHASE=${OMNISTORE_NODE_TEST_PHASE:-}" \
        -e "OMNISTORE_IMMUTABLE_UNAVAILABLE_CHECK=${OMNISTORE_IMMUTABLE_UNAVAILABLE_CHECK:-0}" \
        -e "OMNISTORE_NATIVE_E2E_RESTART=${OMNISTORE_NATIVE_E2E_RESTART:-0}" \
        omnistore-build bash -lc \
        'cd /workspace/OmniChunkStore/tests/integration/sdk/go && go test -mod=readonly -v -count=1 -tags=integration -run "^$1$" .' \
        robustness "$test_name" | tee "$log"
    grep -E "^--- PASS: ${test_name} \\(" "$log"
}

run_replica_case() {
    local test_name=$1
    local log="$result_dir/$test_name-$2.log"
    "${compose[@]}" run --rm -T --no-deps -v "$result_dir:/test-results" \
        -e OMNISTORE_NATIVE_E2E_REFERENCES=/test-results/native-refs.json \
        -e "OMNISTORE_NATIVE_E2E_POOL_ID=$pool_id" \
        -e "OMNISTORE_TEST_CORRUPTION_PHASE=${OMNISTORE_TEST_CORRUPTION_PHASE:-}" \
        -e OMNISTORE_TEST_CORRUPTION_REF=/test-results/corruption-ref.json \
        -e "OMNISTORE_TEST_PARTIAL_DELETE_PHASE=${OMNISTORE_TEST_PARTIAL_DELETE_PHASE:-}" \
        -e OMNISTORE_TEST_PARTIAL_DELETE_REF=/test-results/partial-delete-ref.json \
        -e "OMNISTORE_E2E_MONITORS=$monitors" -e OMNISTORE_E2E_DATA_TRANSPORT=tcp \
        -e GOMODCACHE=/go/pkg/mod omnistore-build bash -lc \
        'cd /workspace/OmniChunkStore/sdk/go && go test -mod=readonly -v -count=1 -tags=integration -run "^$1$" .' \
        robustness "$test_name" | tee "$log"
    grep -E "^--- PASS: ${test_name} \\(" "$log"
}

kill_replicas() {
    local osd service container
    local services=()
    for osd in "$@"; do services+=("omnistore-osd-$osd"); done
    "${compose[@]}" kill -s SIGKILL "${services[@]}"
    for service in "${services[@]}"; do
        container=$("${compose[@]}" ps -aq "$service")
        [[ -n "$container" ]]
        test "$(docker inspect --format '{{.State.Running}} {{.State.ExitCode}}' "$container")" = 'false 137'
    done
}

start_replicas() {
    local osd container
    if (( $# == 0 )); then set -- 1 2 3; fi
    for osd in "$@"; do
        container=$("${compose[@]}" ps -aq "omnistore-osd-$osd")
        [[ -n "$container" ]]
        docker start "$container"
    done
}

restart_replicas() {
    start_replicas "$@"
    wait_for_osd_ready 1 2 3
    wait_for_active_pg
}

read_pg_map() {
    "${compose[@]}" exec -T omnistore-monitor-1 /workspace/OmniChunkStore/build/bin/omnistorectl \
        --monitor "$monitors" --timeout 2s pg list --output json
}

source "$repo_root/tests/lib/readiness.sh"
if [[ "${OMNISTORE_TEST_REPLICA_CORRUPTION:-0}" == 1 ]]; then
    [[ "$pool_mode" == immutable ]]
    mutate_replica_disk() {
        local container
        container=$("${compose[@]}" ps -aq omnistore-osd-3)
        [[ "$(docker inspect --format '{{.State.Running}}' "$container")" == false ]]
        docker run --rm --pull never --network none --volumes-from "$container" \
            -v "$script_dir/fault/immutable-disk-byte.py:/disk-fault.py:ro" --entrypoint python3 \
            "$(docker inspect --format '{{.Image}}' "$container")" /disk-fault.py /var/lib/omnistore/osd-3/file "$1"
    }
    source "$script_dir/immutable/disk-corruption-scenario.sh"
    run_disk_corruption_scenario
    exit 0
fi
case "$pool_mode" in
    mutable) source "$script_dir/mutable/leader-failover-scenario.sh"; run_leader_failover_scenario ;;
    immutable) source "$script_dir/immutable/required-replica-scenario.sh"; run_required_replica_scenario ;;
esac
