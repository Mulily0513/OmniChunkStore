#!/usr/bin/env bash
set -Eeuo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../.." && pwd)"

export OMNISTORE_TEST_SUITE=robustness
export OMNISTORE_TEST_EXECUTE_SCRIPT="$script_dir/execute.sh"
export OMNISTORE_TEST_PG_COUNT="${OMNISTORE_ROBUSTNESS_PG_COUNT:-8}"
export OMNISTORE_TEST_PG_SIZE="${OMNISTORE_ROBUSTNESS_PG_SIZE:-3}"
# Each PG consumes approximately 1 GiB of local SPDK log space on every
# replica. Keep headroom for Blobstore metadata and recovery bookkeeping.
export OMNISTORE_TEST_OSD_DISK_SIZE="${OMNISTORE_ROBUSTNESS_OSD_DISK_SIZE:-12G}"
export OMNISTORE_TEST_PG_TIMEOUT_SEC="${OMNISTORE_ROBUSTNESS_PG_TIMEOUT_SEC:-600}"
export OMNISTORE_TEST_PG_SETTLE_SEC="${OMNISTORE_ROBUSTNESS_PG_SETTLE_SEC:-30}"
exec "$repo_root/tests/lib/orchestrate.sh" "$@"
