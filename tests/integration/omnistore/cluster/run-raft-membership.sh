#!/usr/bin/env bash
# Copyright (c) 2026 OmniStorage contributors.
# omnistore is licensed under Mulan PSL v2.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../../.." && pwd)"
compose_file="${OMNISTORE_COMPOSE_FILE:-$repo_root/deploy/docker/compose/runtime.yml}"
client_service="${OMNISTORE_CLIENT_SERVICE:-omnistore-client}"
client_config="${OMNISTORE_CLIENT_CONFIG:-/workspace/OmniChunkStore/deploy/docker/config/examples/docker/omnistore-client.json}"
osd_config="${OMNISTORE_RAFT_OSD_CONFIG:-/workspace/OmniChunkStore/deploy/docker/config/examples/docker/omnistore-osd-1.json}"
raft_binary="/workspace/OmniChunkStore/build/tests/raft_membership"
host_raft_binary="$repo_root/build/tests/raft_membership"
target_osd_id="${OMNISTORE_RAFT_TARGET_OSD_ID:-1}"
pool_id="${OMNISTORE_RAFT_POOL_ID:-1}"
pg_id="${OMNISTORE_RAFT_PG_ID:-0}"
operation="${OMNISTORE_RAFT_OPERATION:-change}"
pool_version="${OMNISTORE_RAFT_POOL_VERSION:-0}"
nodes="${OMNISTORE_RAFT_NODES:-}"
cpu_mask="${OMNISTORE_RAFT_CPU_MASK:-0x8}"
mem_size_mb="${OMNISTORE_RAFT_MEM_SIZE_MB:-1024}"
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
    echo "[raft-membership] $*" >&2
    exit 1
}

command -v docker >/dev/null 2>&1 || die "docker is required"
[ -x "$host_raft_binary" ] || die "missing $host_raft_binary; run omnistore-build first"
[[ "$operation" == "create" || -n "$nodes" ]] || die \
    "OMNISTORE_RAFT_NODES is required for add/remove/change; this test mutates PG membership"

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

osd_line="$(grep -E "osdid:${target_osd_id}([[:space:]]|$)" <<<"$cluster_map" | head -n 1)"
[ -n "$osd_line" ] || die "OSD $target_osd_id was not found in the cluster map"
osd_addr="$(sed -n 's/.*address:"\([^"]*\)".*/\1/p' <<<"$osd_line")"
# The protobuf text format may render the first field as either
# `value:<port:...` or `value:<... port:...`; match the field itself instead
# of relying on the greedy layout used by the old expression.
osd_port="$(sed -n 's/.*sharded_ports:<key:0 value:<[^>]*port:\([0-9][0-9]*\).*/\1/p' <<<"$osd_line")"
[ -n "$osd_addr" ] || die "failed to resolve address for OSD $target_osd_id"
[ -n "$osd_port" ] || die "failed to resolve TCP port for OSD $target_osd_id"

echo "[raft-membership] operation=$operation target=${osd_addr}:${osd_port} pool=${pool_id} pg=${pg_id}"
echo "[raft-membership] WARNING: this test changes the PG membership"

args=(--no-huge -s "$mem_size_mb" -m "$cpu_mask" \
    -C "$osd_config" -I "$target_osd_id" -o "$osd_addr" -t "$osd_port" \
    -P "$pool_id" -G "$pg_id" -N "$operation" -V "$pool_version")
if [[ "$operation" != "create" ]]; then
    args+=( -O "$nodes" )
fi

"${compose[@]}" run --rm --no-deps \
    --entrypoint timeout \
    "$client_service" "$test_timeout_sec" "$raft_binary" "${args[@]}"

echo "[raft-membership] passed"
