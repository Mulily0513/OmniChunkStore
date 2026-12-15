#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../.." && pwd)"

export OMNISTORE_TEST_SUITE=performance-rados
export OMNISTORE_TEST_EXECUTE_SCRIPT="$repo_root/tests/performance/juicefs/execute.sh"
export OMNISTORE_TEST_CLUSTER_SETUP_SCRIPT="$script_dir/cluster.sh"
export OMNISTORE_TEST_CLUSTER_SETUP_FUNCTION=start_rados_test_cluster
export OMNISTORE_TEST_CLUSTER_COMPOSE_FILE="$repo_root/tests/infrastructure/performance/compose/rados-cluster.yml"
export OMNISTORE_TEST_COMPOSE_OVERLAYS="$repo_root/tests/infrastructure/performance/compose/rados-performance-services.yml"
export OMNISTORE_TEST_COMPOSE_PROFILE=e2e
export OMNISTORE_TEST_REQUIRED_SERVICES="ceph-mon-1 ceph-mon-2 ceph-mon-3 ceph-osd-1 ceph-osd-2 ceph-osd-3 juicefs-meta"
export OMNISTORE_TEST_METADATA_SERVICE=juicefs-meta
export OMNISTORE_TEST_BUILD_SERVICES=juicefs-rados-performance
export OMNISTORE_TEST_BUILD_BASE_SERVICE=
export OMNISTORE_TEST_BUILD_OMNISTORE=0
export OMNISTORE_TEST_IMAGE=omnistorage-juicefs-rados-performance:local
export OMNISTORE_TEST_DOCKERFILE="$repo_root/tests/infrastructure/performance/dockerfiles/juicefs-rados-performance-test.Dockerfile"
export OMNISTORE_TEST_CACHE_VOLUMES="omnistore-test-juicefs-go-mod-cache omnistore-test-juicefs-go-build-cache"
export OMNISTORE_PERF_TEST_SERVICE=juicefs-rados-performance
export OMNISTORE_PERF_STORAGE=ceph
export OMNISTORE_PERF_JUICEFS_BUILD_TAGS=ceph
export OMNISTORE_PERF_ACCESS_KEY=ceph
export OMNISTORE_PERF_SECRET_KEY=client.admin
export OMNISTORE_JUICEFS_ENDPOINT=ceph://juicefs
export OMNISTORE_RADOS_OSD_COUNT="${OMNISTORE_RADOS_OSD_COUNT:-3}"
export OMNISTORE_RADOS_PG_COUNT="${OMNISTORE_RADOS_PG_COUNT:-8}"

export JUICEFS_COMMIT=893c8803db33da86216f68c7b6e37e784fc1ae21
source "$repo_root/deploy/docker/juicefs/prepare.sh"
prepare_juicefs_checkout

exec "$repo_root/tests/lib/orchestrate.sh" "$@"
