#!/usr/bin/env bash
# Copyright (c) 2026 OmniStorage contributors.
# omnistore is licensed under Mulan PSL v2.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../../.." && pwd)"
compose_file="${OMNISTORE_COMPOSE_FILE:-$repo_root/deploy/docker/compose/runtime.yml}"
client_service="${OMNISTORE_CLIENT_SERVICE:-omnistore-client}"
client_config="${OMNISTORE_CLIENT_CONFIG:-/workspace/OmniChunkStore/deploy/docker/config/examples/docker/omnistore-client.json}"
osd_config="${OMNISTORE_PG_OSD_CONFIG:-/workspace/OmniChunkStore/deploy/docker/config/examples/docker/omnistore-osd-1.json}"
snapshot_binary="/workspace/OmniChunkStore/build/tests/snapshot_pg_stress"
host_snapshot_binary="$repo_root/build/tests/snapshot_pg_stress"
osd_id="${OMNISTORE_PG_OSD_ID:-1}"
pool_id="${OMNISTORE_PG_POOL_ID:-1}"
pg_id="${OMNISTORE_PG_ID:-0}"
object_name="${OMNISTORE_PG_OBJECT:-snapshot-pg-test}"
write_count="${OMNISTORE_PG_WRITES:-4}"
io_size="${OMNISTORE_PG_IO_SIZE:-4096}"
cpu_mask="${OMNISTORE_PG_CPU_MASK:-0x8}"
mem_size_mb="${OMNISTORE_PG_MEM_SIZE_MB:-1024}"
no_huge="${OMNISTORE_PG_NO_HUGE:-true}"
test_timeout_sec="${OMNISTORE_TEST_TIMEOUT_SEC:-120}"
client_binary="${OMNISTORE_CLIENT_BINARY:-/workspace/OmniChunkStore/build/bin/admin}"

compose_project="${OMNISTORE_COMPOSE_PROJECT:-}"
if [[ -n "$compose_project" ]]; then
    compose=(docker compose -p "$compose_project" -f "$compose_file")
else
    compose=(docker compose -f "$compose_file")
fi
if [[ -n "${OMNISTORE_COMPOSE_EXTRA_FILES:-}" ]]; then
    read -r -a compose_extra_files <<< "$OMNISTORE_COMPOSE_EXTRA_FILES"
    for extra_file in "${compose_extra_files[@]}"; do
        [[ -n "$extra_file" ]] && compose+=( -f "$extra_file" )
    done
fi

die() {
    echo "[snapshot-pg-stress] $*" >&2
    exit 1
}

command -v docker >/dev/null 2>&1 || die "docker is required"
[ -x "$host_snapshot_binary" ] || die "missing $host_snapshot_binary; run omnistore-build first"

running_services="$("${compose[@]}" ps --status running --services)"
for service in \
    omnistore-monitor-1 omnistore-monitor-2 omnistore-monitor-3 \
    omnistore-osd-1 omnistore-osd-2 omnistore-osd-3; do
    grep -Fxq "$service" <<<"$running_services" || die "$service is not running"
done

cluster_map="$("${compose[@]}" run --rm --no-deps \
    --entrypoint timeout "$client_service" \
    "$test_timeout_sec" "$client_binary" \
    -conf="$client_config" -op=getclustermap -detail 2>&1)" || {
    echo "$cluster_map" >&2
    die "failed to query cluster map"
}

osd_line="$(grep -E "osdid:${osd_id}([[:space:]]|$)" <<<"$cluster_map" | head -n 1)"
[ -n "$osd_line" ] || die "OSD $osd_id was not found in the cluster map"
osd_addr="$(sed -n 's/.*address:"\([^"]*\)".*/\1/p' <<<"$osd_line")"
# The protobuf text format may render the first field as either
# `value:<port:...` or `value:<... port:...`; match the field itself instead
# of requiring a particular whitespace/angle-bracket layout.
osd_port="$(sed -n 's/.*sharded_ports:<key:0 value:<[^>]*port:\([0-9][0-9]*\).*/\1/p' <<<"$osd_line")"
[ -n "$osd_addr" ] || die "failed to resolve address for OSD $osd_id"
[ -n "$osd_port" ] || die "failed to resolve TCP port for OSD $osd_id"

echo "[snapshot-pg-stress] target=${osd_addr}:${osd_port} pool=${pool_id} pg=${pg_id} object=${object_name}"

spdk_args=(-m "$cpu_mask" -s "$mem_size_mb" -C "$osd_config" \
    -I "$osd_id" -o "$osd_addr" -t "$osd_port" -P "$pool_id" -G "$pg_id")
if [[ "$no_huge" == "1" || "$no_huge" == "true" ]]; then
    spdk_args+=(--no-huge)
fi

run_mode() {
    local mode="$1"
    echo "[snapshot-pg-stress] mode=$mode"
    "${compose[@]}" run --rm --no-deps \
        --entrypoint timeout \
        -e "OMNISTORE_PG_MODE=$mode" \
        -e "OMNISTORE_PG_OBJECT=$object_name" \
        -e "OMNISTORE_PG_WRITES=$write_count" \
        -e "OMNISTORE_PG_IO_SIZE=$io_size" \
        "$client_service" \
        "$test_timeout_sec" "$snapshot_binary" "${spdk_args[@]}"
}

run_mode write
run_mode read

echo "[snapshot-pg-stress] passed"
