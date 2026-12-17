#!/usr/bin/env bash
set -euo pipefail

config=$1
client_config=$2
repo=/workspace/OmniChunkStore
osd="$repo/build/bin/chunkserver"
ctl=("$repo/build/bin/omnistorectl" "--config=$client_config" --timeout 2s)
data=$(jq -er .osd_local_dir "$config")
endpoint=$(jq -er .osd_management_address "$config")
case "${OMNISTORE_OSD_INTERRUPT_MODE:-0}" in
    0) spdk_args=() ;;
    1) spdk_args=(--interrupt-mode) ;;
    *) echo "OMNISTORE_OSD_INTERRUPT_MODE must be 0 or 1" >&2; exit 2 ;;
esac
mkdir -p "$data"
if [[ ! -f "$data/core_size" ]]; then
    if [[ ! -f "$data/disk" ]]; then
        truncate -s "${OMNISTORE_OSD_DISK_SIZE:-2G}" "$data/file"
        printf '%s/file\n' "$data" > "$data/disk"
    fi
    "$osd" "${spdk_args[@]}" -C "$config" --mkfs -S "${OMNISTORE_OSD_CORE_SIZE:-1}" -N 0
fi
if [[ ! -s "$data/osd_uuid" ]]; then
    echo "Missing $data/osd_uuid: recover the formatted device UUID before registering; do not reformat" >&2
    exit 1
fi
uuid=$(<"$data/osd_uuid")
for attempt in {1..20}; do
    if "${ctl[@]}" osd register "$uuid" "$endpoint"; then
        exec "$osd" "${spdk_args[@]}" -C "$config" -N 0
    fi
    sleep 1
done
exit 1
