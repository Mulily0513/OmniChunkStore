#!/usr/bin/env bash
set -euo pipefail

node=$1
repo=/workspace/OmniChunkStore
osd="$repo/build/bin/chunkserver"
conf="$repo/tests/infrastructure/common/config/omnistore-test-cluster/omnistore-osd-$node.json"
data="/var/lib/omnistore/osd-$node"
case "${OMNISTORE_OSD_INTERRUPT_MODE:-0}" in
    0) spdk_args=() ;;
    1) spdk_args=(--interrupt-mode) ;;
    *) echo "OMNISTORE_OSD_INTERRUPT_MODE must be 0 or 1" >&2; exit 2 ;;
esac
mkdir -p "$data"
if [[ ! -f "$data/core_size" ]]; then
    printf '%s/file\n' "$data" > "$data/disk"
    truncate -s "${OMNISTORE_OSD_DISK_SIZE:-8G}" "$data/file"
    "$osd" "${spdk_args[@]}" -C "$conf" --mkfs -S "${OMNISTORE_OSD_CORE_SIZE:-1}" -N 0
fi
exec "$osd" "${spdk_args[@]}" -C "$conf" -N 0
