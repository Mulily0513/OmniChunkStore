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
monitors="${OMNISTORE_E2E_MONITORS:-omnistore-monitor-1:3333,omnistore-monitor-2:3333,omnistore-monitor-3:3333}"

result_dir="${OMNISTORE_TEST_RESULT_DIR:?test orchestrator required}"
case "${OMNISTORE_TEST_POOL_MODE:?}" in
  mutable) test_name=TestDockerClusterGoSDK ;;
  immutable) test_name=TestNativeWriteOnceCluster ;;
  *) echo "unexpected integration pool mode: $OMNISTORE_TEST_POOL_MODE" >&2; exit 2 ;;
esac
docker compose "${compose_args[@]}" run --rm -T --no-deps \
  -v "$result_dir:/test-results" \
  -e OMNISTORE_GO_SDK_E2E=1 -e GOMODCACHE=/go/pkg/mod \
  -e "OMNISTORE_E2E_MONITORS=$monitors" -e OMNISTORE_E2E_DATA_TRANSPORT=tcp \
  -e OMNISTORE_NODE_TEST_SHARDS \
  -e OMNISTORE_NATIVE_E2E_REFERENCES=/test-results/native-refs.json \
  omnistore-build \
  bash -lc '
    set -euo pipefail
    cd /workspace/OmniChunkStore
    source tests/infrastructure/common/integration-topology.sh
    ctl=(build/bin/omnistorectl --monitor "$OMNISTORE_E2E_MONITORS")
    "${ctl[@]}" pg list --output json > /test-results/integration-pg-map.json
    "${ctl[@]}" osd list --output json > /test-results/integration-osd-map.json
    pool=$(jq -er '\''[.pools | to_entries[] | select(.value == "fb") | .key] | if length == 1 then .[0] else error("expected one fb pool") end'\'' /test-results/integration-pg-map.json)
    verify_integration_topology "$pool" "$2" 1 /test-results/integration-pg-map.json /test-results/integration-osd-map.json \
      | tee /test-results/integration-topology.json
    export OMNISTORE_NATIVE_E2E_POOL_ID="$pool" OMNISTORE_E2E_POOL_ID="$pool"
    cd /workspace/OmniChunkStore/tests/integration/sdk/go
    go test -mod=readonly -v -count=1 -tags=integration -run "^$1$" .
    if [[ "$1" == TestNativeWriteOnceCluster ]]; then
      cd /workspace/OmniChunkStore/sdk/go
      go test -mod=readonly -v -count=1 -tags=integration -run "^TestLiveImmutableReplicaContents$" .
    fi
  ' \
  integration "$test_name" "$OMNISTORE_TEST_POOL_MODE" \
  | tee "$result_dir/sdk.log"
grep -E "^--- PASS: ${test_name} \\(" "$result_dir/sdk.log"
if [[ "$test_name" == TestNativeWriteOnceCluster ]]; then
  grep -E '^--- PASS: TestLiveImmutableReplicaContents \(' "$result_dir/sdk.log"
fi
