#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.

wait_for_rados_cluster() {
    local timeout_sec="${OMNISTORE_RADOS_TIMEOUT_SEC:-180}"
    local rados_service="${OMNISTORE_RADOS_SERVICE:-ceph-mon-1}"
    local node_services=(ceph-mon-1 ceph-mon-2 ceph-mon-3 ceph-osd-1 ceph-osd-2 ceph-osd-3)
    local metadata_service="${OMNISTORE_TEST_METADATA_SERVICE:-juicefs-meta}"

    for attempt in $(seq 1 "$timeout_sec"); do
        local exited_osds
        exited_osds="$("${compose[@]}" ps --all --status exited --services ceph-osd-1 ceph-osd-2 ceph-osd-3 2>/dev/null)" || return 1
        if [[ -n "$exited_osds" ]]; then
            echo "[rados] OSD startup failed: $exited_osds" >&2
            "${compose[@]}" logs --no-color --tail=40 ceph-osd-1 ceph-osd-2 ceph-osd-3 >&2 || true
            return 1
        fi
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
        "${compose[@]}" exec -T "$rados_service" ceph osd pool create "$pool" "$pg_count" "$pg_count" || return 1
    fi
    "${compose[@]}" exec -T "$rados_service" ceph osd pool set "$pool" size "$pool_size" || return 1
    "${compose[@]}" exec -T "$rados_service" ceph osd pool set "$pool" min_size "${OMNISTORE_RADOS_POOL_MIN_SIZE:-3}" || return 1
    "${compose[@]}" exec -T "$rados_service" ceph osd pool set "$pool" pg_autoscale_mode off || return 1
    "${compose[@]}" exec -T "$rados_service" ceph osd pool set "$pool" compression_mode none || return 1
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

verify_rados_baseline() {
    # A requested platform/setting is not runtime proof. Save the actual
    # image architecture, cgroup budgets and native OSD configuration before
    # allowing JuiceFS to benchmark this backend.
    local service container_id image_id architecture id option value
    local evidence="$result_dir/rados-baseline"
    mkdir -p "$evidence" || return 1
    for service in ceph-mon-1 ceph-mon-2 ceph-mon-3 ceph-osd-1 ceph-osd-2 ceph-osd-3 juicefs-meta; do
        container_id="$("${compose[@]}" ps -q "$service")" || return 1
        [[ -n "$container_id" ]] || return 1
        docker inspect "$container_id" | jq '.[0] | {
            name: .Name, image: .Config.Image, image_id: .Image,
            cpu_quota: .HostConfig.NanoCpus, memory_limit: .HostConfig.Memory
        }' >"$evidence/$service.container.json" || return 1
        image_id="$(docker inspect -f '{{.Image}}' "$container_id")" || return 1
        architecture="$(docker image inspect -f '{{.Architecture}}' "$image_id")" || return 1
        [[ "$architecture" == arm64 ]] || { echo "[rados] non-native image: $service $architecture" >&2; return 1; }
        printf '%s\n' "$architecture" >"$evidence/$service.architecture.txt"
    done
    "${compose[@]}" exec -T ceph-mon-1 ceph --version >"$evidence/version.txt" || return 1
    "${compose[@]}" exec -T ceph-mon-1 ceph quorum_status --format json >"$evidence/quorum.json" || return 1
    jq -e '.quorum | length == 3' "$evidence/quorum.json" >/dev/null || return 1
    "${compose[@]}" exec -T ceph-mon-1 ceph osd tree --format json >"$evidence/osd-tree.json" || return 1
    jq -e '[.nodes[] | select(.type == "host")] | length == 3' "$evidence/osd-tree.json" >/dev/null || return 1
    "${compose[@]}" exec -T ceph-mon-1 ceph osd pool ls detail --format json >"$evidence/pools.json" || return 1
    jq -e --arg pool "${OMNISTORE_RADOS_POOL:-juicefs}" \
        --argjson pg "${OMNISTORE_RADOS_PG_COUNT:-8}" \
        --argjson size "${OMNISTORE_RADOS_POOL_SIZE:-3}" \
        --argjson min_size "${OMNISTORE_RADOS_POOL_MIN_SIZE:-3}" \
        '.[] | select(.pool_name == $pool) | .size == $size and .min_size == $min_size and
         .pg_num == $pg and .pg_placement_num == $pg and .pg_autoscale_mode == "off"' \
        "$evidence/pools.json" >/dev/null || return 1
    for id in 0 1 2; do
        service="ceph-osd-$((id + 1))"
        "${compose[@]}" exec -T "$service" cat "/var/lib/ceph/osd/ceph-$id/type" >"$evidence/$service.type" || return 1
        [[ "$(cat "$evidence/$service.type")" == bluestore ]] || return 1
        "${compose[@]}" exec -T "$service" stat -c '%F %s' "/var/lib/ceph/osd/ceph-$id/block" \
            >"$evidence/$service.block.txt" || return 1
        for option in osd_objectstore bluestore_csum_type bluestore_compression_mode \
            bluestore_cache_autotune bluestore_cache_size osd_memory_target \
            bluestore_default_buffered_read bluestore_default_buffered_write \
            bluestore_cache_meta_ratio bluestore_cache_kv_ratio bluestore_cache_kv_onode_ratio; do
            "${compose[@]}" exec -T "$service" ceph \
                --admin-daemon "/run/ceph/ceph-osd.$id.asok" config get "$option" \
                >"$evidence/$service.$option.json" || return 1
        done
        for option in osd_objectstore bluestore_csum_type bluestore_compression_mode; do
            value="$(jq -er --arg key "$option" '.[$key]' "$evidence/$service.$option.json")" || return 1
            case "$option:$value" in
                osd_objectstore:bluestore|bluestore_csum_type:crc32c|bluestore_compression_mode:none) ;;
                *) echo "[rados] unexpected $service $option=$value" >&2; return 1 ;;
            esac
        done
        for option in bluestore_cache_autotune bluestore_default_buffered_read bluestore_default_buffered_write; do
            jq -e --arg key "$option" '.[$key] == "false" or .[$key] == false' \
                "$evidence/$service.$option.json" >/dev/null || return 1
        done
        jq -e --argjson bytes "$((${OMNISTORE_RADOS_CACHE_MB:-512} * 1024 * 1024))" \
            '(.bluestore_cache_size | tonumber) == $bytes' \
            "$evidence/$service.bluestore_cache_size.json" >/dev/null || return 1
        jq -e --argjson bytes "$((${OMNISTORE_RADOS_OSD_MEMORY_TARGET_MB:-2048} * 1024 * 1024))" \
            '(.osd_memory_target | tonumber) == $bytes' \
            "$evidence/$service.osd_memory_target.json" >/dev/null || return 1
        jq -e '(.bluestore_cache_meta_ratio | tonumber) == 0.5' \
            "$evidence/$service.bluestore_cache_meta_ratio.json" >/dev/null || return 1
        jq -e '(.bluestore_cache_kv_ratio | tonumber) == 0.46' \
            "$evidence/$service.bluestore_cache_kv_ratio.json" >/dev/null || return 1
        jq -e '(.bluestore_cache_kv_onode_ratio | tonumber) == 0.04' \
            "$evidence/$service.bluestore_cache_kv_onode_ratio.json" >/dev/null || return 1
    done
    # Fail early on stale Debian/librados 16 benchmark images rather than
    # disabling modern CephX authentication to accommodate an old client.
    "${compose_with_profile[@]}" run --rm -T --no-deps juicefs-rados-performance bash -lc '
        set -euo pipefail
        test "$(uname -m)" = aarch64
        test "$(rpm -q --qf "%{VERSION}" librados2)" = 20.2.4
        test "$(rpm -q --qf "%{VERSION}" librados-devel)" = 20.2.4
        rpm -q librados2 librados-devel
        go version
        fusermount3 --version
    ' >"$evidence/client-runtime.txt" 2>&1 || {
        cat "$evidence/client-runtime.txt" >&2
        echo "[rados] rebuild the benchmark client image with matching native librados" >&2
        return 1
    }
    echo "[rados] verified native ARM64, 3 MON / 3 BlueStore OSD hosts, fixed PGs and durable three-replica baseline"
}

start_rados_test_cluster() {
    local architecture
    architecture="$(docker info --format '{{.Architecture}}')"
    case "$architecture" in
        aarch64|arm64) ;;
        *) echo "[rados] this ARM64 baseline requires a native ARM64 Docker engine, not emulation" >&2; return 1 ;;
    esac
    run_logged start-rados-cluster "${compose_with_profile[@]}" up -d \
        ceph-mon-1 ceph-mon-2 ceph-mon-3 \
        ceph-osd-1 ceph-osd-2 ceph-osd-3 juicefs-meta
    run_logged wait-for-rados wait_for_rados_cluster
    run_logged configure-rados-pool configure_rados_pool
    run_logged verify-rados-baseline verify_rados_baseline
}
