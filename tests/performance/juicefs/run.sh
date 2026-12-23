#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../.." && pwd)"

export OMNISTORE_TEST_SUITE=performance
export OMNISTORAGE_PLATFORM=linux/amd64
export OMNISTORE_TEST_POOL_MODE=immutable
export OMNISTORE_TEST_EXECUTE_SCRIPT="$script_dir/execute.sh"
export OMNISTORE_TEST_COMPOSE_OVERLAYS="$repo_root/tests/infrastructure/common/compose/juicefs-runtime.yml:$repo_root/tests/infrastructure/performance/compose/juicefs-performance-services.yml"
export OMNISTORE_TEST_COMPOSE_PROFILE=e2e
export OMNISTORE_TEST_CLUSTER_SERVICES=juicefs-meta
export OMNISTORE_TEST_START_SERVICES=juicefs-meta
export OMNISTORE_TEST_METADATA_SERVICE=juicefs-meta
export OMNISTORE_TEST_BUILD_SERVICES=juicefs-performance
export OMNISTORE_TEST_IMAGE=omnistorage-juicefs-performance:local
export OMNISTORE_TEST_DOCKERFILE="$repo_root/tests/infrastructure/performance/dockerfiles/juicefs-performance-test.Dockerfile"
export OMNISTORE_TEST_CACHE_VOLUMES="omnistore-test-performance-go-mod-cache omnistore-test-performance-go-build-cache"
export OMNISTORE_TEST_PG_COUNT="${OMNISTORE_PERF_PG_COUNT:-8}"
export OMNISTORE_TEST_PG_SIZE="${OMNISTORE_PERF_PG_SIZE:-3}"
export OMNISTORE_TEST_METRICS_SAMPLING="${OMNISTORE_PERF_METRICS_SAMPLING:-1}"
export OMNISTORE_TEST_METRICS_INTERVAL_SEC="${OMNISTORE_PERF_METRICS_INTERVAL_SEC:-1}"
# The standard benchmark uses uring without OCF. Native CQ notification avoids
# dedicating three cores to idle polling; deployments keep their own default.
export OMNISTORE_OSD_INTERRUPT_MODE="${OMNISTORE_PERF_INTERRUPT_MODE:-${OMNISTORE_OSD_INTERRUPT_MODE:-1}}"
case "$OMNISTORE_OSD_INTERRUPT_MODE" in
    0|1) ;;
    *) echo "OMNISTORE_PERF_INTERRUPT_MODE must be 0 or 1" >&2; exit 2 ;;
esac
# Keep the default identical to the historical baseline.  Performance runs
# can opt into multiple SPDK reactors while assigning non-overlapping core
# ranges to the three OSDs, e.g. OMNISTORE_PERF_OSD_CORE_SIZE=2.
perf_core_size="${OMNISTORE_PERF_OSD_CORE_SIZE:-${OMNISTORE_OSD_CORE_SIZE:-1}}"
if [[ ! "$perf_core_size" =~ ^[1-9][0-9]*$ ]]; then
    echo "OMNISTORE_PERF_OSD_CORE_SIZE must be a positive integer" >&2
    exit 1
fi
export OMNISTORE_OSD_CORE_SIZE="$perf_core_size"
export OMNISTORE_OSD_1_CORE_ID="${OMNISTORE_PERF_OSD_1_CORE_ID:-0}"
export OMNISTORE_OSD_2_CORE_ID="${OMNISTORE_PERF_OSD_2_CORE_ID:-$perf_core_size}"
export OMNISTORE_OSD_3_CORE_ID="${OMNISTORE_PERF_OSD_3_CORE_ID:-$((perf_core_size * 2))}"
# Immutable PGs have no Raft disk logs; reserve capacity for the benchmark data.
export OMNISTORE_TEST_OSD_DISK_SIZE="${OMNISTORE_PERF_OSD_DISK_SIZE:-4G}"
export OMNISTORE_TEST_PG_TIMEOUT_SEC="${OMNISTORE_PERF_PG_TIMEOUT_SEC:-600}"

export JUICEFS_COMMIT="${JUICEFS_COMMIT:-d410c07f257ed6d83b44fda0fef3ec209c483fda}"
source "$repo_root/deploy/docker/juicefs/prepare.sh"
prepare_juicefs_checkout

exec "$repo_root/tests/lib/orchestrate.sh" "$@"
