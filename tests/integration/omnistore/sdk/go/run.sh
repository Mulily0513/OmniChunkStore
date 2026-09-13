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
env_args=(-e OMNISTORE_GO_SDK_E2E=1)
if [[ -n "${OMNISTORE_E2E_MONITORS:-}" ]]; then
  env_args+=( -e "OMNISTORE_E2E_MONITORS=$OMNISTORE_E2E_MONITORS" )
fi

if [[ "${OMNISTORE_GO_SDK_E2E:-0}" != "1" ]]; then
  echo "[go-sdk] skipped: set OMNISTORE_GO_SDK_E2E=1 to run the Docker E2E" >&2
  exit 0
fi

docker compose "${compose_args[@]}" run --rm --no-deps \
  "${env_args[@]}" \
  omnistore-build \
  bash -lc "cd /workspace/OmniChunkStore/tests/integration/omnistore/sdk/go && go test -count=1 -tags=integration ./..."
