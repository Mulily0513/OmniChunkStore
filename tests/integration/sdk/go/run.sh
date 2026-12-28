#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../../../" && pwd)"
compose_file="$repo_root/deploy/docker/compose/runtime.yml"
compose_project="${OMNISTORE_COMPOSE_PROJECT:-omnistorage}"
compose_args=(-p "$compose_project" -f "$compose_file")
if [[ -n "${OMNISTORE_COMPOSE_OVERRIDE:-}" ]]; then
  compose_args+=( -f "$OMNISTORE_COMPOSE_OVERRIDE" )
fi
if [[ -n "${OMNISTORE_COMPOSE_EXTRA_FILES:-}" ]]; then
  read -r -a compose_extra_files <<< "$OMNISTORE_COMPOSE_EXTRA_FILES"
  for extra_file in "${compose_extra_files[@]}"; do
    [[ -n "$extra_file" ]] && compose_args+=( -f "$extra_file" )
  done
fi
monitors="${OMNISTORE_E2E_MONITORS:-${OMNISTORE_TEST_MONITOR_HOST:-omnistore-monitor-1}:3333,omnistore-monitor-1:3333,omnistore-monitor-2:3333,omnistore-monitor-3:3333}"

result_dir="${OMNISTORE_TEST_RESULT_DIR:?test orchestrator required}"
docker compose "${compose_args[@]}" run --rm -T --no-deps \
  -v "$result_dir:/test-results" \
  -e OMNISTORE_GO_SDK_E2E=1 -e GOMODCACHE=/go/pkg/mod \
  -e "OMNISTORE_E2E_MONITORS=$monitors" -e OMNISTORE_E2E_DATA_TRANSPORT=tcp \
  -e OMNISTORE_NATIVE_E2E_REFERENCES=/test-results/native-refs.json \
  omnistore-build \
  bash -lc 'set -euo pipefail; /workspace/OmniChunkStore/build/bin/omnistorectl --monitor "$OMNISTORE_E2E_MONITORS" pool create --name immutable-e2e --mode immutable --pg-count 2 --pg-size 3; cd /workspace/OmniChunkStore/tests/integration/sdk/go; go test -mod=readonly -v -count=1 -tags=integration -run "^Test(DockerClusterGoSDK|NativeWriteOnceCluster)$" .' \
  | tee "$result_dir/sdk.log"
grep -E '^--- PASS: TestDockerClusterGoSDK \(' "$result_dir/sdk.log"
grep -E '^--- PASS: TestNativeWriteOnceCluster \(' "$result_dir/sdk.log"
