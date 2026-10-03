#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../.." && pwd)"
configured_endpoint="${OMNISTORE_JUICEFS_ENDPOINT:-}"
metadata_url="${OMNISTORE_PERF_METADATA_URL:-redis://juicefs-meta:6379/3}"
test_service="${OMNISTORE_PERF_TEST_SERVICE:-juicefs-performance}"
result_dir="${OMNISTORE_TEST_RESULT_DIR:?OMNISTORE_TEST_RESULT_DIR is required}"
result_name="${result_dir##*/}"
success_marker="$result_dir/juicefs-bench.success"
container_success_marker="/workspace/OmniChunkStore/tests/results/${result_name}/juicefs-bench.success"
rm -f -- "$success_marker"

compose=(docker compose --profile e2e -p "$OMNISTORE_COMPOSE_PROJECT" -f "$OMNISTORE_COMPOSE_FILE")
if [[ -n "${OMNISTORE_COMPOSE_EXTRA_FILES:-}" ]]; then
    read -r -a compose_extra_files <<< "$OMNISTORE_COMPOSE_EXTRA_FILES"
    for extra_file in "${compose_extra_files[@]}"; do
        [[ -n "$extra_file" ]] && compose+=( -f "$extra_file" )
    done
fi

if [[ -n "$configured_endpoint" ]]; then
    endpoint="$configured_endpoint"
else
    endpoint=""
    for monitor in omnistore-monitor-1 omnistore-monitor-2 omnistore-monitor-3; do
        monitor_container="$("${compose[@]}" ps -q "$monitor" 2>/dev/null || true)"
        if [[ -z "$monitor_container" ]]; then
            continue
        fi

        # The current Monitor implementation exposes its gRPC service only
        # while it is the elected leader. Inspect the running container so the
        # performance test measures the data path instead of follower retries.
        if docker exec "$monitor_container" sh -lc \
            "ss -ltn 2>/dev/null | awk '\$4 ~ /:3333$/ { found=1 } END { exit(found ? 0 : 1) }'"; then
            endpoint="omnistore://pool?pool-id=1&mon=${monitor}:3333"
            echo "[performance] using Monitor leader ${monitor}:3333"
            break
        fi
    done

    if [[ -z "$endpoint" ]]; then
        endpoint="omnistore://pool?pool-id=1&mon=omnistore-monitor-1:3333,omnistore-monitor-2:3333,omnistore-monitor-3:3333"
        echo "[performance] no Monitor leader detected; using configured monitor list" >&2
    fi
fi

set +e
"${compose[@]}" run --rm -T --no-deps \
    -e "JFS_METADATA_URL=$metadata_url" \
    -e "OMNISTORE_JUICEFS_ENDPOINT=$endpoint" \
    -e "OMNISTORE_PERF_STORAGE=${OMNISTORE_PERF_STORAGE:-omnistore}" \
    -e "OMNISTORE_PERF_ACCESS_KEY=${OMNISTORE_PERF_ACCESS_KEY:-}" \
    -e "OMNISTORE_PERF_SECRET_KEY=${OMNISTORE_PERF_SECRET_KEY:-}" \
    -e "OMNISTORE_PERF_METADATA_URL=$metadata_url" \
    -e "OMNISTORE_PERF_THREADS=${OMNISTORE_PERF_THREADS:-4}" \
    -e "OMNISTORE_PERF_BIG_FILE_SIZE=${OMNISTORE_PERF_BIG_FILE_SIZE:-64M}" \
    -e "OMNISTORE_PERF_SMALL_FILE_SIZE=${OMNISTORE_PERF_SMALL_FILE_SIZE:-128K}" \
    -e "OMNISTORE_PERF_SMALL_FILE_COUNT=${OMNISTORE_PERF_SMALL_FILE_COUNT:-100}" \
    -e "OMNISTORE_PERF_BENCH_BLOCK_SIZE=${OMNISTORE_PERF_BENCH_BLOCK_SIZE:-1M}" \
    -e "OMNISTORE_PERF_CACHE_SIZE=${OMNISTORE_PERF_CACHE_SIZE:-0}" \
    -e "OMNISTORE_PERF_TIMEOUT_SEC=${OMNISTORE_PERF_TIMEOUT_SEC:-300}" \
    -e "OMNISTORE_PERF_SUCCESS_MARKER=$container_success_marker" \
    -e "OMNISTORE_PERF_FORMAT_BLOCK_SIZE=${OMNISTORE_PERF_FORMAT_BLOCK_SIZE:-4M}" \
    -e SKIP_DROP_CACHES=true \
    "$test_service" bash -lc "/workspace/OmniChunkStore/tests/performance/juicefs/bench.sh"
run_rc=$?
set -e
if (( run_rc != 0 )); then
    exit "$run_rc"
fi
if [[ ! -f "$success_marker" ]]; then
    echo "[performance] benchmark exited without a success marker" >&2
    exit 1
fi
