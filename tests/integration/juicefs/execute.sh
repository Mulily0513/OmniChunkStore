#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../.." && pwd)"
endpoint="${OMNISTORE_JUICEFS_ENDPOINT:-omnistore://pool?pool-id=1&mon=omnistore-monitor-1:3333,omnistore-monitor-2:3333,omnistore-monitor-3:3333}"

compose=(docker compose -p "$OMNISTORE_COMPOSE_PROJECT" -f "$OMNISTORE_COMPOSE_FILE")
if [[ -n "${OMNISTORE_COMPOSE_EXTRA_FILES:-}" ]]; then
    read -r -a compose_extra_files <<< "$OMNISTORE_COMPOSE_EXTRA_FILES"
    for extra_file in "${compose_extra_files[@]}"; do
        [[ -n "$extra_file" ]] && compose+=( -f "$extra_file" )
    done
fi

juicefs_common_env=(
    -e "OMNISTORE_JUICEFS_ENDPOINT=$endpoint"
    -e "JFS_METADATA_URL=redis://juicefs-meta:6379/1"
)

"${compose[@]}" run --rm -T --no-deps \
    "${juicefs_common_env[@]}" \
    juicefs-test bash -lc '
        set -euo pipefail
        status=0
        tests=(
            "./pkg/object|^(TestOmniStoreAgainstCluster|TestOmniStoreSupportedObjectContractAgainstCluster|TestOmniStoreCancelledRequestsAgainstCluster|TestChunkedEncryptedOmniStoreAgainstCluster)$"
            "./pkg/chunk|^(TestOmniStoreCachedStoreAgainstCluster|TestOmniStoreCachedStoreBoundariesAgainstCluster|TestOmniStoreCachedStoreConcurrentReadAgainstCluster|TestOmniStoreCachedStorePrefetchAgainstCluster|TestOmniStoreCachedStoreWritebackAgainstCluster|TestOmniStoreCachedStoreCompressedAgainstCluster)$"
            "./pkg/fs|^TestOmniStoreFileSystemAgainstCluster$"
            "./pkg/vfs|^TestOmniStoreVFSIOAgainstCluster$"
            "./pkg/gateway|^TestOmniStoreGatewayDataAgainstCluster$"
            "./pkg/sync|^TestOmniStoreCheckpointAgainstCluster$"
        )
        for test in "${tests[@]}"; do
            package="${test%%|*}"
            run_pattern="${test#*|}"
            echo "[integration] JuiceFS package ${package}"
            if ! go test -vet=off -parallel 1 -count=1 -timeout=30m -run "${run_pattern}" "${package}"; then
                status=1
            fi
        done
        exit "${status}"
    '

"${compose[@]}" run --rm -T --no-deps \
    "${juicefs_common_env[@]}" \
    -e "OMNISTORE_JUICEFS_COMPACT_TEST=1" \
    juicefs-test bash -lc '
        set -euo pipefail
        go test -vet=off -count=1 -timeout=30m -run "^TestCompact$" ./pkg/vfs
    '

e2e_compose=("${compose[@]}" --profile e2e)
"${e2e_compose[@]}" run --rm -T --no-deps \
    "${juicefs_common_env[@]}" \
    -e "OMNISTORE_JUICEFS_CMD_METADATA=redis://juicefs-meta:6379" \
    -e "OMNISTORE_JUICEFS_CMD_ENDPOINT=$endpoint" \
    -e "OMNISTORE_JUICEFS_INTEGRATION_TARGETS=all" \
    -e "MINIO_ROOT_USER=testUser" \
    -e "MINIO_ROOT_PASSWORD=testUserPassword" \
    juicefs-e2e bash -lc '
        set -euo pipefail
        go test -vet=off -count=1 -timeout=30m -run "^TestIntegration$" ./cmd -v
    '
