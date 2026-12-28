#!/usr/bin/env bash
# SPDX-License-Identifier: MulanPSL-2.0
set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
cd "$repo"
scenario=${1:-healthy}
case "$scenario" in
    healthy) fault=0 ;;
    fault) fault=1 ;;
    *) echo "unknown LocalStore smoke scenario: $scenario" >&2; exit 2 ;;
esac
build_dir="${BUILD_DIR:-build}"
cmake --build "$build_dir" --target localstore_smoke

scratch="$(mktemp -d)"
cleanup() {
    rm -f -- "$scratch/device" "$scratch/bdev.json"
    rmdir -- "$scratch"
}
trap cleanup EXIT
truncate -s 2G "$scratch/device"
jq -n --arg filename "$scratch/device" '{
    subsystems: [{subsystem: "bdev", config: [{
        method: "bdev_uring_create",
        params: {name: "LocalStoreSmoke", filename: $filename, block_size: 512}
    }]}]
}' > "$scratch/bdev.json"

OMNISTORE_LOCALSTORE_SMOKE_FAULT="$fault" timeout -k 10 90 "$build_dir/tests/localstore_smoke" \
    --no-huge --no-pci -m "${LOCALSTORE_TEST_CORE_MASK:-0x1}" -s 2048 --json "$scratch/bdev.json"
echo "[localstore] SPDK io_uring $scenario smoke passed"
