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
pool_id="${OMNISTORE_PG_POOL_ID:-1}"
pg_id="${OMNISTORE_PG_ID:-0}"
object_name="${OMNISTORE_PG_OBJECT:-snapshot-pg-test}"
write_count="${OMNISTORE_PG_WRITES:-4}"
io_size="${OMNISTORE_PG_IO_SIZE:-4096}"
cpu_mask="${OMNISTORE_PG_CPU_MASK:-0x8}"
mem_size_mb="${OMNISTORE_PG_MEM_SIZE_MB:-1024}"
no_huge="${OMNISTORE_PG_NO_HUGE:-true}"
test_timeout_sec="${OMNISTORE_TEST_TIMEOUT_SEC:-120}"
client_binary="${OMNISTORE_CLIENT_BINARY:-/workspace/OmniChunkStore/build/bin/omnistorectl}"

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
command -v jq >/dev/null 2>&1 || die "jq is required"
[ -x "$host_snapshot_binary" ] || die "missing $host_snapshot_binary; run omnistore-build first"

running_services="$("${compose[@]}" ps --status running --services)"
for service in \
    omnistore-monitor-1 omnistore-monitor-2 omnistore-monitor-3 \
    omnistore-osd-1 omnistore-osd-2 omnistore-osd-3; do
    grep -Fxq "$service" <<<"$running_services" || die "$service is not running"
done

spdk_args=(-m "$cpu_mask" -s "$mem_size_mb" -C "$osd_config" -P "$pool_id" -G "$pg_id")
if [[ "$no_huge" == "1" || "$no_huge" == "true" ]]; then
    spdk_args+=(--no-huge)
fi

run_mode() {
    local mode="$1"
    local pg_map osd_map leader_route leader_id shard osd endpoint address port
    pg_map="$(query pg list)" || die "failed to query PG map"
    leader_route="$(jq -er --arg pool "$pool_id" --argjson pg "$pg_id" '
        .pgs[$pool].pi[]? | select((.pgid // 0) == $pg and (.observed_leader_term // 0) > 0) |
        [(.observed_leader_id // 0), (.coreindex // 0)] | @tsv
    ' <<<"$pg_map")" || die "no observed leader for PG $pool_id.$pg_id"
    IFS=$'\t' read -r leader_id shard <<<"$leader_route"
    osd_map="$(query osd list)" || die "failed to query OSD map"
    endpoint="$(jq -er --argjson leader "$leader_id" --arg shard "$shard" '
        .osds[]? | select((.osdid // 0) == $leader and .isup) |
        . as $osd | .sharded_ports[$shard] | select(.port > 0) |
        [$osd.address, .port] | @tsv
    ' <<<"$osd_map")" || die "no endpoint for OSD $leader_id Shard $shard"
    IFS=$'\t' read -r address port <<<"$endpoint"
    echo "[snapshot-pg-stress] mode=$mode target=$address:$port shard=$shard pool=$pool_id pg=$pg_id object=$object_name"
    "${compose[@]}" run --rm --no-deps \
        --entrypoint timeout \
        -e "OMNISTORE_PG_MODE=$mode" \
        -e "OMNISTORE_PG_OBJECT=$object_name" \
        -e "OMNISTORE_PG_WRITES=$write_count" \
        -e "OMNISTORE_PG_IO_SIZE=$io_size" \
        "$client_service" \
        "$test_timeout_sec" "$snapshot_binary" "${spdk_args[@]}" -I "$leader_id" -o "$address" -t "$port"
}

query() {
    "${compose[@]}" run --rm -T --no-deps --entrypoint timeout "$client_service" \
        "$test_timeout_sec" "$client_binary" --config="$client_config" "$@" --output json
}

run_mode write
run_mode read

echo "[snapshot-pg-stress] passed"
