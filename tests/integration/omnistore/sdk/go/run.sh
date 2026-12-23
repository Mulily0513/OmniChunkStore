#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../../../../" && pwd)"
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
env_args=(-e OMNISTORE_GO_SDK_E2E=1 -e GOMODCACHE=/go/pkg/mod -e "OMNISTORE_E2E_MONITORS=$monitors")

if [[ "${OMNISTORE_GO_SDK_E2E:-0}" != "1" ]]; then
  echo "[go-sdk] skipped: set OMNISTORE_GO_SDK_E2E=1 to run the Docker E2E" >&2
  exit 0
fi

result_dir="${OMNISTORE_TEST_RESULT_DIR:?test orchestrator required}"
env_args+=(-e "OMNISTORE_NATIVE_E2E_REFERENCES=/workspace/OmniChunkStore/tests/results/$(basename "$result_dir")/native-refs.json")

docker compose "${compose_args[@]}" run --rm --no-deps \
  "${env_args[@]}" \
  omnistore-build \
  bash -lc 'set -euo pipefail; /workspace/OmniChunkStore/build/bin/omnistorectl --monitor "$OMNISTORE_E2E_MONITORS" pool create --name immutable-e2e --mode immutable --pg-count 2 --pg-size 3; cd /workspace/OmniChunkStore/tests/integration/omnistore/sdk/go; go test -v -count=1 -tags=integration ./...'

survivors=(omnistore-osd-1 omnistore-osd-2)
echo "[go-sdk] stop required replica OSD 3: no Put may report success"
docker compose "${compose_args[@]}" kill -s SIGKILL omnistore-osd-3
if docker compose "${compose_args[@]}" run --rm --no-deps \
  "${env_args[@]}" -e OMNISTORE_IMMUTABLE_UNAVAILABLE_CHECK=1 \
  omnistore-build bash -lc "cd /workspace/OmniChunkStore/tests/integration/omnistore/sdk/go; go test -v -count=1 -tags=integration -run '^TestDockerImmutableUnavailable$' ./..."; then
  :
else
  test_rc=$?
  echo "[go-sdk] replica fault test failed; collecting surviving OSD logs" >&2
  docker compose "${compose_args[@]}" logs --no-color --tail 200 "${survivors[@]}" >&2 || true
  exit "$test_rc"
fi

echo "[go-sdk] crash and restart all three OSDs; preserve only this run's volumes"
docker compose "${compose_args[@]}" kill -s SIGKILL "${survivors[@]}"
docker compose "${compose_args[@]}" start omnistore-osd-1 omnistore-osd-2 omnistore-osd-3
docker compose "${compose_args[@]}" run --rm --no-deps \
  "${env_args[@]}" -e OMNISTORE_NATIVE_E2E_RESTART=1 \
  omnistore-build bash -lc "cd /workspace/OmniChunkStore/tests/integration/omnistore/sdk/go; go test -v -count=1 -tags=integration -run '^TestNativeWriteOnceCluster$' ./..."
