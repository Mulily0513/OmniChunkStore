#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../.." && pwd)"

export OMNISTORE_TEST_SUITE=juicefs
export OMNISTORE_TEST_POOL_MODE=immutable
export OMNISTORE_TEST_PG_SIZE=3
export OMNISTORE_TEST_EXECUTE_SCRIPT="$script_dir/execute.sh"
export OMNISTORE_TEST_COMPOSE_OVERLAYS="$repo_root/tests/infrastructure/common/compose/juicefs-runtime.yml:$repo_root/tests/infrastructure/integration/compose/juicefs-integration-services.yml"
export OMNISTORE_TEST_CLUSTER_SERVICES=juicefs-meta
export OMNISTORE_TEST_START_SERVICES=juicefs-meta
export OMNISTORE_TEST_METADATA_SERVICE=juicefs-meta
export OMNISTORE_TEST_BUILD_SERVICES=juicefs-e2e
export OMNISTORE_TEST_IMAGE=omnistorage-juicefs-e2e:local
export OMNISTORE_TEST_DOCKERFILE="$repo_root/tests/infrastructure/integration/dockerfiles/juicefs-integration-test.Dockerfile"
export OMNISTORE_TEST_CACHE_VOLUMES="omnistore-test-juicefs-go-mod-cache omnistore-test-juicefs-go-build-cache"

case "${1:-}" in
    '') export JUICEFS_COMMIT="${JUICEFS_COMMIT:-d410c07f257ed6d83b44fda0fef3ec209c483fda}" ;;
    --extended)
        export OMNISTORE_TEST_EXECUTE_SCRIPT="$script_dir/extended.sh"
        export OMNISTORE_TEST_COMPOSE_PROFILE=extended
        export OMNISTORE_TEST_BUILD_SERVICES=juicefs-test
        export OMNISTORE_TEST_IMAGE=omnistorage-juicefs-test:local
        ;;
    *) echo "Usage: $0 [--extended]" >&2; exit 2 ;;
esac

source "$repo_root/deploy/docker/juicefs/prepare.sh"
prepare_juicefs_checkout

exec "$repo_root/tests/lib/orchestrate.sh"
