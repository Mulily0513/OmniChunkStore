#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.

configure_noout() {
    local client_service="omnistore-client"
    local monitor_host="${OMNISTORE_TEST_MONITOR_HOST:-omnistore-monitor-1}"

    # Docker Desktop can briefly starve an already running OSD while another
    # SPDK process starts. Keep the fresh test cluster from permanently
    # transitioning that OSD from in to out during this startup window.
    echo "[test] disabling automatic OSD out transitions for startup"
    "${compose[@]}" run --rm -T --no-deps \
        --entrypoint bash \
        -e "OMNISTORE_TEST_MONITOR_HOST=$monitor_host" \
        "$client_service" \
        -lc '
            set -euo pipefail
            client=/workspace/OmniChunkStore/build/bin/omnistorectl
            source_config=/workspace/OmniChunkStore/deploy/docker/config/examples/docker/omnistore-client.json
            config=/tmp/omnistore-client.json
            sed "s#\"mon_rpc_address\": \"[^\"]*\"#\"mon_rpc_address\": \"${OMNISTORE_TEST_MONITOR_HOST}\"#" \
                "${source_config}" >"${config}"
            timeout_sec="${OMNISTORE_TEST_MONITOR_RPC_TIMEOUT_SEC:-120}"
            for attempt in $(seq 1 "${timeout_sec}"); do
                if output="$(${client} --config="${config}" cluster set noout 2>&1)"; then
                    echo "${output}"
                    exit 0
                fi
                if (( attempt == 1 || attempt % 15 == 0 )); then
                    echo "[test] monitor management RPC is not ready (attempt ${attempt}/${timeout_sec}): ${output}" >&2
                fi
                if (( attempt == timeout_sec )); then
                    echo "${output}" >&2
                    exit 1
                fi
                sleep 1
            done
        '
}

verify_osd_disk_size() {
    local expected_size="${OMNISTORE_OSD_DISK_SIZE}"
    local expected_bytes
    local suffix
    local value
    local osd_id
    local container
    local path
    local actual_bytes

    if [[ "$expected_size" =~ ^([0-9]+)([KMG])$ ]]; then
        value="${BASH_REMATCH[1]}"
        suffix="${BASH_REMATCH[2]}"
    else
        echo "[test] unsupported OSD disk size: $expected_size" >&2
        return 1
    fi

    case "$suffix" in
        K) expected_bytes=$((value * 1024));;
        M) expected_bytes=$((value * 1024 * 1024));;
        G) expected_bytes=$((value * 1024 * 1024 * 1024));;
    esac

    for osd_id in 1 2 3; do
        container="$("${compose[@]}" ps -q "omnistore-osd-$osd_id")"
        [[ -n "$container" ]] || {
            echo "[test] OSD $osd_id container is missing" >&2
            return 1
        }
        path="/var/lib/omnistore/osd-$osd_id/file"
        actual_bytes="$(docker exec "$container" stat -c %s "$path" 2>/dev/null || true)"
        if [[ ! "$actual_bytes" =~ ^[0-9]+$ ]] || (( actual_bytes < expected_bytes )); then
            echo "[test] OSD $osd_id disk is ${actual_bytes:-missing} bytes; expected at least $expected_bytes" >&2
            return 1
        fi
        if [[ "${OMNISTORE_TEST_OSD_REQUIRE_TCP:-0}" == 1 ]]; then
            if [[ "$(docker exec "$container" cat "/var/lib/omnistore/osd-$osd_id/bdev_type")" != uring ]]; then
                echo "[test] OSD $osd_id did not format an SPDK io_uring device" >&2
                return 1
            fi
        fi
    done
    if [[ "${OMNISTORE_TEST_OSD_REQUIRE_TCP:-0}" == 1 ]]; then
        echo '[test] data transport=tcp; persisted SPDK bdev type=uring on all OSDs'
    fi
    echo "[test] OSD disk guard: all OSD files are at least $expected_size"
}

create_test_pool() {
    local timeout_sec="${OMNISTORE_TEST_POOL_TIMEOUT_SEC:-180}"
    local pg_count="${OMNISTORE_TEST_PG_COUNT:-1}"
    local pg_size="${OMNISTORE_TEST_PG_SIZE:-3}"
    local pool_mode="${OMNISTORE_TEST_POOL_MODE:-mutable}"
    local client_service="omnistore-client"
    local monitor_host="${OMNISTORE_TEST_MONITOR_HOST:-omnistore-monitor-1}"

    if [[ ! "$pg_count" =~ ^[1-9][0-9]*$ || ! "$pg_size" =~ ^[1-9][0-9]*$ ]]; then
        echo "[test] PG count and size must be positive integers (count=$pg_count size=$pg_size)" >&2
        return 1
    fi

    case "$pool_mode" in
        mutable|immutable) ;;
        *) echo "[test] unsupported Pool mode: $pool_mode" >&2; return 1 ;;
    esac

    echo "[test] waiting up to ${timeout_sec}s for all OSDs to register (mode=${pool_mode}, pgcount=${pg_count}, pgsize=${pg_size})"
    "${compose[@]}" run --rm -T --no-deps \
        --entrypoint bash \
        -e "OMNISTORE_TEST_POOL_TIMEOUT_SEC=$timeout_sec" \
        -e "OMNISTORE_TEST_PG_COUNT=$pg_count" \
        -e "OMNISTORE_TEST_PG_SIZE=$pg_size" \
        -e "OMNISTORE_TEST_POOL_MODE=$pool_mode" \
        -e "OMNISTORE_TEST_MONITOR_HOST=$monitor_host" \
        "$client_service" \
        -lc '
            set -euo pipefail
            client=/workspace/OmniChunkStore/build/bin/omnistorectl
            timeout_sec="${OMNISTORE_TEST_POOL_TIMEOUT_SEC}"
            pg_count="${OMNISTORE_TEST_PG_COUNT}"
            pg_size="${OMNISTORE_TEST_PG_SIZE}"
            endpoints="${OMNISTORE_TEST_MONITOR_HOST}:3333,omnistore-monitor-1:3333,omnistore-monitor-2:3333,omnistore-monitor-3:3333"
            for attempt in $(seq 1 "${timeout_sec}"); do
                output="$(${client} --monitor="$endpoints" pool create \
                    --name=fb --mode="${OMNISTORE_TEST_POOL_MODE}" \
                    --pg-count="${pg_count}" --pg-size="${pg_size}" --failure-domain=osd 2>&1 || true)"
                if grep -Eiq '\''pool .* created'\'' <<<"${output}"; then
                    echo "${output}"
                    exit 0
                fi
                if (( attempt == 1 || attempt % 15 == 0 )); then
                    echo "[test] createpool is not ready (attempt ${attempt}/${timeout_sec}): ${output}" >&2
                fi
                if (( attempt == timeout_sec )); then
                    echo "${output}" >&2
                    exit 1
                fi
                sleep 1
            done
        '
}
