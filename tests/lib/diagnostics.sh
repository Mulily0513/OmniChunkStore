#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.

check_command() {
    command -v "$1" >/dev/null 2>&1 || {
        echo "[test] required command not found: $1" >&2
        exit 1
    }
}

check_disk_space() {
    local available_kb
    local minimum_kb="${OMNISTORE_TEST_MIN_FREE_KB:-8388608}"

    available_kb="$(df -Pk "$repo_root" | awk 'NR == 2 {print $4}')"
    if [[ -z "$available_kb" || ! "$available_kb" =~ ^[0-9]+$ ]]; then
        echo "[test] unable to determine available disk space" >&2
        return 1
    fi
    if (( available_kb < minimum_kb )); then
        echo "[test] aborting: only $((available_kb / 1024 / 1024)) GiB free; minimum is $((minimum_kb / 1024 / 1024)) GiB" >&2
        return 1
    fi
    echo "[test] disk guard: $((available_kb / 1024 / 1024)) GiB free"
}

check_background_omnistore() {
    # A performance result is not meaningful while another OSD process is
    # competing for the same Docker Desktop VM.  In particular, SPDK reactors
    # are pinned to one core, so an unrelated cluster can turn a normal I/O
    # completion into a false multi-second storage regression.
    if [[ "${OMNISTORE_TEST_ALLOW_BACKGROUND_CLUSTER:-0}" == "1" ]]; then
        echo "[test] background OmniStore check bypassed by OMNISTORE_TEST_ALLOW_BACKGROUND_CLUSTER=1"
        return 0
    fi

    if [[ "${suite:-}" != "performance" && "${suite:-}" != "performance-rados" ]]; then
        return 0
    fi

    local background_osds
    # `docker ps` also lists paused containers. Pausing the developer/test
    # clusters is the supported way to reserve Docker Desktop resources for a
    # benchmark, so only running OSDs should block an isolated run.
    background_osds="$(docker ps --filter status=running --format '{{.Names}}' | rg 'omnistore.*osd' || true)"
    if [[ -n "$background_osds" ]]; then
        echo "[test] aborting performance run: existing OmniStore OSD containers would contaminate the benchmark:" >&2
        printf '%s\n' "$background_osds" >&2
        echo "[test] stop or pause those clusters first, or explicitly set OMNISTORE_TEST_ALLOW_BACKGROUND_CLUSTER=1" >&2
        return 1
    fi
}

run_logged() {
    local name="$1"
    local command_rc
    shift
    check_disk_space
    echo
    echo "[test] >>> $name"
    set +e
    "$@" 2>&1 | tee "$result_dir/$name.log"
    command_rc="${PIPESTATUS[0]}"
    set -e
    if (( command_rc != 0 )); then
        return "$command_rc"
    fi
    check_disk_space
    echo "[test] <<< $name passed"
}

cleanup_temporary_project() {
    # Compose shutdown can block while an SPDK reactor is unwinding.  Kill
    # only this run's containers first, then remove the exact resources that
    # carry this Compose project label.  Never use a global prune here: the
    # developer clusters and their shared caches must remain untouched.
    set +e
    "${compose_with_profile[@]}" kill >/dev/null 2>&1
    "${compose_with_profile[@]}" down -v --remove-orphans --timeout 5 >/dev/null 2>&1

    local container_ids
    container_ids="$(docker ps -aq --filter "label=com.docker.compose.project=$project_name")"
    if [[ -n "$container_ids" ]]; then
        docker rm -f $container_ids >/dev/null 2>&1
    fi

    local volume_ids
    volume_ids="$(docker volume ls -q --filter "label=com.docker.compose.project=$project_name")"
    if [[ -n "$volume_ids" ]]; then
        docker volume rm $volume_ids >/dev/null 2>&1
    fi

    local network_ids
    network_ids="$(docker network ls -q --filter "label=com.docker.compose.project=$project_name")"
    if [[ -n "$network_ids" ]]; then
        docker network rm $network_ids >/dev/null 2>&1
    fi

    # Build and Go dependency caches are shared inputs, not test data. They
    # are deliberately retained so the next suite uses the same binaries and
    # does not create another copy of the toolchain. Remove them explicitly
    # only when a caller opts in.
    if [[ "${OMNISTORE_TEST_CLEAN_CACHE:-0}" == "1" ]]; then
        local cache_volume
        for cache_volume in "${cache_volumes[@]}"; do
            docker volume rm "$cache_volume" >/dev/null 2>&1 || true
        done
    fi
    set -e
}

collect_cluster_diagnostics() {
    local rc=$?
    trap - EXIT
    local log_tail="${OMNISTORE_TEST_LOG_TAIL:-2000}"

    # Keep a bounded copy even for successful runs.  Performance results are
    # not actionable if the temporary cluster is removed before its slow-I/O
    # and retry evidence has been captured.
    set +e
    collect_runtime_metrics
    "${compose_with_profile[@]}" logs --no-color --tail="$log_tail" >"$result_dir/compose.log" 2>&1
  grep -E 'slow osd request|slow object_store|object_store stages|slow monitor rpc|Monitor gRPC request failed|tcp-rpc|RPC request failed' \
        "$result_dir/compose.log" >"$result_dir/slow-io.log" 2>/dev/null || true
    set -e

    if [[ "$rc" -ne 0 ]]; then
        echo "[test] failed; collecting diagnostics before cleanup"
        "${compose_with_profile[@]}" ps >"$result_dir/compose-ps.txt" 2>&1
        echo "[test] diagnostics: $result_dir"
    else
        echo "[test] all suites passed"
        echo "[test] results: $result_dir"
    fi

    echo "[test] removing temporary Compose project: $project_name"
    cleanup_temporary_project
    exit "$rc"
}

collect_runtime_metrics() {
    local service endpoint output_file
    local services=(
        omnistore-monitor-1
        omnistore-monitor-2
        omnistore-monitor-3
        omnistore-osd-1
        omnistore-osd-2
        omnistore-osd-3
    )

    for service in "${services[@]}"; do
        if [[ "$service" == omnistore-monitor-* ]]; then
            endpoint="http://127.0.0.1:3332/metrics"
        else
            endpoint="http://127.0.0.1:9100/metrics"
        fi
        output_file="$result_dir/${service}.metrics"
        # The build image contains curl. A failed scrape is recorded as a
        # bounded diagnostic and must never hide the original test result.
        "${compose_with_profile[@]}" exec -T "$service" \
            curl --fail --silent --show-error --max-time 5 "$endpoint" \
            >"$output_file" 2>"$output_file.error" || true
    done
}
