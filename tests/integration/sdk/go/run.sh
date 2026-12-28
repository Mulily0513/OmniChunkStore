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
compose=(docker compose "${compose_args[@]}")
run_sdk() {
  local phase=$1
  "${compose[@]}" run --rm -T --no-deps \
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
    ctl=("$PWD/build/bin/omnistorectl" --monitor "$OMNISTORE_E2E_MONITORS")
    phase=$3
    pg_map=/test-results/integration-pg-map-$phase.json
    osd_map=/test-results/integration-osd-map-$phase.json
    topology=/test-results/integration-topology-$phase.json
    "${ctl[@]}" pg list --output json > "$pg_map"
    "${ctl[@]}" osd list --output json > "$osd_map"
    pool=$(jq -er '\''[.pools | to_entries[] | select(.value == "fb") | .key] | if length == 1 then .[0] else error("expected one fb pool") end'\'' "$pg_map")
    verify_integration_topology "$pool" "$2" 1 "$pg_map" "$osd_map" | tee "$topology"
    export OMNISTORE_NATIVE_E2E_POOL_ID="$pool" OMNISTORE_E2E_POOL_ID="$pool"
    if [[ "$phase" == baseline ]]; then
      cd /workspace/OmniChunkStore/tests/integration/sdk/go
      go test -mod=readonly -v -count=1 -tags=integration -run "^$1$" .
    fi
    cd /workspace/OmniChunkStore/sdk/go
    OMNISTORE_MULTI_PG_MANIFEST=/test-results/multi-pg.json \
      OMNISTORE_MULTI_PG_TOPOLOGY="$topology" OMNISTORE_MULTI_PG_PHASE="$phase" \
      go test -mod=readonly -v -count=1 -tags=integration -run "^TestLiveMultiPG$" .
    if [[ "$1" == TestNativeWriteOnceCluster ]]; then
      go test -mod=readonly -v -count=1 -tags=integration -run "^TestLiveImmutableReplicaContents$" .
    elif [[ "$phase" == reopen ]]; then
      isolation_pool=$(create_integration_isolation_pool /test-results/isolation-pg-map.json "${ctl[@]}")
      OMNISTORE_TEST_ISOLATION_POOL_ID="$isolation_pool" \
        go test -mod=readonly -v -count=1 -tags=integration -run "^TestLiveMixedPoolIsolation$" .
    fi
  ' \
  integration "$test_name" "$OMNISTORE_TEST_POOL_MODE" "$phase" \
  | tee "$result_dir/sdk-$phase.log"
  if [[ "$phase" == baseline ]]; then
    grep -E "^--- PASS: ${test_name} \\(" "$result_dir/sdk-$phase.log"
  fi
  grep -E '^--- PASS: TestLiveMultiPG \(' "$result_dir/sdk-$phase.log"
  if [[ "$test_name" == TestNativeWriteOnceCluster ]]; then
    grep -E '^--- PASS: TestLiveImmutableReplicaContents \(' "$result_dir/sdk-$phase.log"
  elif [[ "$phase" == reopen ]]; then
    grep -E '^--- PASS: TestLiveMixedPoolIsolation \(' "$result_dir/sdk-$phase.log"
  fi
}

scrape_raft_metrics() {
  "${compose[@]}" exec -T "omnistore-osd-$1" curl -fsS --max-time 3 http://127.0.0.1:9100/metrics
}

run_sdk baseline
if [[ "$OMNISTORE_TEST_POOL_MODE" == mutable ]]; then
  source "$repo_root/tests/infrastructure/common/integration-topology.sh"
  verify_mutable_apply "$result_dir/integration-topology-baseline.json" "$result_dir/mutable-apply-baseline" scrape_raft_metrics
fi
source "$repo_root/tests/lib/readiness.sh"
services=(omnistore-osd-{1,2,3})
containers=()
for service in "${services[@]}"; do
  container=$("${compose[@]}" ps -q "$service")
  [[ -n "$container" ]]
  containers+=("$container")
done
docker kill --signal=TERM "${containers[@]}"
for container in "${containers[@]}"; do
  exit_status=$(timeout 60s docker wait "$container")
  if [[ "$exit_status" != 0 ]]; then
    echo "[integration] OSD container $container did not exit cleanly: $exit_status" >&2
    exit 1
  fi
done
"${compose[@]}" start "${services[@]}"
for index in "${!services[@]}"; do
  [[ "$("${compose[@]}" ps -q "${services[$index]}")" == "${containers[$index]}" ]]
done
wait_for_osd_ready
wait_for_active_pg
run_sdk reopen
echo TCP_URING_CLEAN_REOPEN_PASS
