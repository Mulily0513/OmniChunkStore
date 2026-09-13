#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.

wait_for_rados_cluster() {
    local timeout_sec="${OMNISTORE_RADOS_TIMEOUT_SEC:-180}"
    local rados_service="${OMNISTORE_RADOS_SERVICE:-ceph-mon-1}"
    local node_services=(ceph-mon-1 ceph-mon-2 ceph-mon-3 ceph-osd-1 ceph-osd-2 ceph-osd-3)
    local metadata_service="${OMNISTORE_TEST_METADATA_SERVICE:-juicefs-meta}"

    for attempt in $(seq 1 "$timeout_sec"); do
        running="$("${compose[@]}" ps --status running --services 2>/dev/null || true)"
        if grep -Fxq "$metadata_service" <<<"$running"; then
            local all_nodes_running=true
            for node_service in "${node_services[@]}"; do
                grep -Fxq "$node_service" <<<"$running" || all_nodes_running=false
            done
            if [[ "$all_nodes_running" != true ]]; then
                sleep 1
                continue
            fi
            osd_status="$("${compose[@]}" exec -T "$rados_service" ceph osd stat 2>&1 || true)"
            redis_container="$("${compose[@]}" ps -q "$metadata_service" 2>/dev/null || true)"
            redis_ready=false
            if [[ -n "$redis_container" ]] &&
                [[ "$(docker exec "$redis_container" redis-cli ping 2>/dev/null || true)" == "PONG" ]]; then
                redis_ready=true
            fi
            expected_osds="${OMNISTORE_RADOS_OSD_COUNT:-3}"
            if [[ "$redis_ready" == true ]] &&
                grep -Eq "${expected_osds} osds: ${expected_osds} up.*${expected_osds} in" <<<"$osd_status"; then
                echo "$osd_status"
                echo "[rados] Ceph RADOS and Redis are ready"
                return 0
            fi
            if (( attempt == 1 || attempt % 15 == 0 )); then
                echo "[rados] waiting for Ceph/Redis readiness (attempt ${attempt}/${timeout_sec})"
                echo "$osd_status"
            fi
        fi
        sleep 1
    done

    echo "[rados] Ceph cluster did not become ready" >&2
    "${compose[@]}" ps >&2 || true
    "${compose[@]}" logs --no-color --tail=200 \
        ceph-mon-1 ceph-mon-2 ceph-mon-3 \
        ceph-osd-1 ceph-osd-2 ceph-osd-3 >&2 || true
    return 1
}

configure_rados_pool() {
    local rados_service="${OMNISTORE_RADOS_SERVICE:-ceph-mon-1}"
    local pool="${OMNISTORE_RADOS_POOL:-juicefs}"
    local pg_count="${OMNISTORE_RADOS_PG_COUNT:-8}"
    local pool_size="${OMNISTORE_RADOS_POOL_SIZE:-3}"

    if ! "${compose[@]}" exec -T "$rados_service" ceph osd pool ls --format plain | grep -Fxq "$pool"; then
        "${compose[@]}" exec -T "$rados_service" ceph osd pool create "$pool" "$pg_count" "$pg_count"
    fi
    "${compose[@]}" exec -T "$rados_service" ceph osd pool set "$pool" size "$pool_size"
    "${compose[@]}" exec -T "$rados_service" ceph osd pool set "$pool" min_size "${OMNISTORE_RADOS_POOL_MIN_SIZE:-2}"
    "${compose[@]}" exec -T "$rados_service" ceph osd pool application enable "$pool" juicefs >/dev/null 2>&1 || true

    # Do not use `ceph pg ls-by-pool` here. That query is serviced by the
    # Ceph Manager in this image, while the fair baseline intentionally has
    # no extra MGR container. MON/OSD readiness plus a committed pool
    # definition is sufficient; the first JuiceFS RADOS I/O will wait for the
    # PGs to become usable.
    pool_status="$("${compose[@]}" exec -T "$rados_service" ceph osd pool ls detail 2>&1 || true)"
    if grep -Fq "'${pool}' replicated" <<<"$pool_status"; then
        echo "$pool_status"
        echo "[rados] pool $pool is configured"
        return 0
    fi

    echo "[rados] pool $pool was not committed" >&2
    echo "$pool_status" >&2
    return 1
}

start_rados_test_cluster() {
    run_logged start-rados-cluster "${compose_with_profile[@]}" up -d \
        ceph-mon-1 ceph-mon-2 ceph-mon-3 \
        ceph-osd-1 ceph-osd-2 ceph-osd-3 juicefs-meta
    run_logged wait-for-rados wait_for_rados_cluster
    run_logged configure-rados-pool configure_rados_pool
}
