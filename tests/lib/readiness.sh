#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.

wait_for_services() {
    local attempt
    local running
    local service

    for attempt in $(seq 1 60); do
        running="$("${compose[@]}" ps --status running --services 2>/dev/null || true)"
        local ready=true
        for service in "${cluster_services[@]}"; do
            if ! grep -Fxq "$service" <<<"$running"; then
                ready=false
                break
            fi
        done
        if [[ "$ready" == true ]]; then
            local leader_host=""
            for service in omnistore-monitor-1 omnistore-monitor-2 omnistore-monitor-3; do
                local monitor_container
                monitor_container="$("${compose[@]}" ps -q "$service" 2>/dev/null || true)"
                if [[ -n "$monitor_container" ]] &&
                    docker exec "$monitor_container" nc -z "$service" 3333 >/dev/null 2>&1; then
                    leader_host="$service"
                    break
                fi
            done
            local meta_ready=true
            if [[ -n "$metadata_service" ]]; then
                local meta_container
                meta_container="$("${compose[@]}" ps -q "$metadata_service" 2>/dev/null || true)"
                if [[ -z "$meta_container" ]] ||
                    [[ "$(docker exec "$meta_container" redis-cli ping 2>/dev/null || true)" != "PONG" ]]; then
                    meta_ready=false
                fi
            fi
            if [[ "$meta_ready" == true ]] && [[ -n "$leader_host" ]]; then
                export OMNISTORE_TEST_MONITOR_HOST="$leader_host"
                if [[ -n "$metadata_service" ]]; then
                    echo "[test] Monitor RPC and metadata service are ready ($leader_host)"
                else
                    echo "[test] Monitor RPC is ready ($leader_host)"
                fi
                return 0
            fi
        fi
        sleep 1
    done

    echo "[test] services did not become ready within 60 seconds" >&2
    "${compose[@]}" ps >&2 || true
    return 1
}

wait_for_osd_ready() {
    local timeout_sec="${OMNISTORE_TEST_OSD_TIMEOUT_SEC:-600}"
    local monitor_host="${OMNISTORE_TEST_MONITOR_HOST:-omnistore-monitor-1}"
    local expected_osds=("$@")
    local expected_osds_csv

    if (( ${#expected_osds[@]} == 0 )); then
        expected_osds=(1 2 3)
    fi
    expected_osds_csv="$(IFS=,; echo "${expected_osds[*]}")"

    echo "[test] waiting up to ${timeout_sec}s for OSDs ${expected_osds_csv} to report up/in"
    local osd_service="omnistore-osd-${expected_osds[${#expected_osds[@]}-1]}"
    if ! "${compose[@]}" exec -T \
        -e "OMNISTORE_TEST_OSD_TIMEOUT_SEC=$timeout_sec" \
        -e "OMNISTORE_TEST_EXPECTED_OSDS=$expected_osds_csv" \
        -e "OMNISTORE_TEST_OSD_REQUIRE_TCP=${OMNISTORE_TEST_OSD_REQUIRE_TCP:-0}" \
        -e "OMNISTORE_TEST_MONITOR_HOST=$monitor_host" \
        "$osd_service" bash -c '
            set -euo pipefail
            client=/workspace/OmniChunkStore/build/bin/omnistorectl
            source_config=/workspace/OmniChunkStore/deploy/docker/config/examples/docker/omnistore-client.json
            config=/tmp/omnistore-client.json
            sed "s#\"mon_rpc_address\": \"[^\"]*\"#\"mon_rpc_address\": \"${OMNISTORE_TEST_MONITOR_HOST}\"#" \
                "${source_config}" >"${config}"
            timeout_sec="${OMNISTORE_TEST_OSD_TIMEOUT_SEC}"
            IFS="," read -r -a expected_osds <<<"${OMNISTORE_TEST_EXPECTED_OSDS}"
            for attempt in $(seq 1 "${timeout_sec}"); do
                output="$(${client} --config="${config}" osd list --output json 2>&1 || true)"
                ready_count=0
                for osd_id in "${expected_osds[@]}"; do
                    if jq -e --argjson id "$osd_id" ".osds // [] | any(.osdid == \$id and .isup and .isin)" <<<"${output}" >/dev/null 2>&1; then
                        if [[ "$OMNISTORE_TEST_OSD_REQUIRE_TCP" == 1 ]]; then
                            endpoints="$(jq -r --argjson id "$osd_id" "[.osds[] | select(.osdid == \$id) | .sharded_ports[] | .endpoints[] | select(.transport == 1) | [.address, .port]] | .[] | @tsv" <<<"$output")"
                            [[ -n "$endpoints" ]] || continue
                            reachable=1
                            while read -r address port; do
                                if ! nc -z -w 1 "$address" "$port" 2>/dev/null; then
                                    reachable=0
                                    break
                                fi
                            done <<< "$endpoints"
                            (( reachable )) || continue
                        fi
                        ready_count=$((ready_count + 1))
                    fi
                done
                expected_count="${#expected_osds[@]}"
                if [[ "${ready_count}" -eq "${expected_count}" ]]; then
                    echo "${output}"
                    exit 0
                fi
                if (( attempt == 1 || attempt % 15 == 0 )); then
                    echo "[test] only ${ready_count}/${expected_count} requested OSDs are up/in (attempt ${attempt}/${timeout_sec}): ${output}" >&2
                fi
                if (( attempt == timeout_sec )); then
                    echo "${output}" >&2
                    exit 1
                fi
                sleep 1
            done
        '; then
        "${compose[@]}" ps -a >&2
        "${compose[@]}" logs --no-color --tail=80 "$osd_service" >&2
        return 1
    fi
}

wait_for_active_pg() {
    local timeout_sec="${OMNISTORE_TEST_PG_TIMEOUT_SEC:-180}"
    local settle_sec="${OMNISTORE_TEST_PG_SETTLE_SEC:-30}"
    local pg_count="${OMNISTORE_TEST_PG_COUNT:-1}"
    local client_service="omnistore-client"
    local monitor_host="${OMNISTORE_TEST_MONITOR_HOST:-omnistore-monitor-1}"

    if [[ ! "$pg_count" =~ ^[1-9][0-9]*$ ]]; then
        echo "[test] PG count must be a positive integer (count=$pg_count)" >&2
        return 1
    fi

    "${compose[@]}" run --rm -T --no-deps \
        --entrypoint bash \
        -e "OMNISTORE_TEST_PG_TIMEOUT_SEC=$timeout_sec" \
        -e "OMNISTORE_TEST_PG_SETTLE_SEC=$settle_sec" \
        -e "OMNISTORE_TEST_PG_COUNT=$pg_count" \
        -e "OMNISTORE_TEST_MONITOR_HOST=$monitor_host" \
        "$client_service" \
        -lc '
            set -euo pipefail
            client=/workspace/OmniChunkStore/build/bin/omnistorectl
            source_config=/workspace/OmniChunkStore/deploy/docker/config/examples/docker/omnistore-client.json
            config=/tmp/omnistore-client.json
            sed "s#\"mon_rpc_address\": \"[^\"]*\"#\"mon_rpc_address\": \"${OMNISTORE_TEST_MONITOR_HOST}\"#" \
                "${source_config}" >"${config}"
            timeout_sec="${OMNISTORE_TEST_PG_TIMEOUT_SEC}"
            settle_sec="${OMNISTORE_TEST_PG_SETTLE_SEC}"
            expected_pg_count="${OMNISTORE_TEST_PG_COUNT}"
            stable_since=0
            for attempt in $(seq 1 "${timeout_sec}"); do
                output="$(${client} --config="${config}" pg list --output json 2>&1 || true)"
                active_count="$(jq "[.pgs[]?.pi[]? | select(.state == 2)] | length" <<<"${output}" 2>/dev/null || echo 0)"
                if [[ "${active_count}" -ge "${expected_pg_count}" ]]; then
                    if [[ "${stable_since}" -eq 0 ]]; then
                        stable_since="${SECONDS}"
                        echo "${output}"
                        echo "[test] ${active_count}/${expected_pg_count} PGs are active; requiring ${settle_sec}s of continuous health"
                    fi
                    stable_for=$((SECONDS - stable_since))
                    if (( stable_for >= settle_sec )); then
                        echo "${output}"
                        echo "[test] PGs remained active for ${stable_for}s"
                        exit 0
                    fi
                else
                    if [[ "${stable_since}" -ne 0 ]]; then
                        echo "[test] PG health was lost after $((SECONDS - stable_since))s; restarting the stability window" >&2
                    fi
                    stable_since=0
                    if (( attempt == 1 || attempt % 15 == 0 )); then
                        echo "[test] only ${active_count}/${expected_pg_count} PGs are active (attempt ${attempt}/${timeout_sec}): ${output}" >&2
                    fi
                fi
                if (( attempt == timeout_sec )); then
                    echo "${output}" >&2
                    exit 1
                fi
                sleep 1
            done
        '
}
