#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../.." && pwd)"

pool_mode=${1:?usage: run.sh mutable|immutable}
case "$pool_mode" in
    mutable|immutable) ;;
    *) echo "invalid integration pool mode: $pool_mode" >&2; exit 2 ;;
esac
shift
export OMNISTORE_TEST_SUITE="integration-tcp-uring-$pool_mode"
export OMNISTORE_TEST_POOL_MODE="$pool_mode"
source "$repo_root/tests/infrastructure/common/integration-topology.sh"
export OMNISTORE_TEST_PG_COUNT="$integration_pgs" OMNISTORE_TEST_PG_SIZE="$integration_replicas"
export OMNISTORE_OSD_CORE_SIZE="$integration_shards"
export OMNISTORE_OSD_1_CORE_ID=0 OMNISTORE_OSD_2_CORE_ID="$integration_shards" OMNISTORE_OSD_3_CORE_ID="$((2 * integration_shards))"
if [[ "$pool_mode" == mutable ]]; then
    export OMNISTORE_TEST_OSD_DISK_SIZE="${OMNISTORE_TEST_OSD_DISK_SIZE:-$integration_mutable_disk_size}"
fi
printf '[integration] backend=tcp-uring transport=tcp storage=uring pool=%s osds=%s shards_per_osd=%s pgs=%s replicas=%s\n' \
    "$pool_mode" "$integration_replicas" "$integration_shards" "$integration_pgs" "$integration_replicas"
export OMNISTORE_TEST_OSD_REQUIRE_TCP=1
export OMNISTORE_TEST_EXECUTE_SCRIPT="$script_dir/execute.sh"
exec "$repo_root/tests/lib/orchestrate.sh" "$@"
