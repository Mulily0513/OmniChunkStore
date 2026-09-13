#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# OmniChunkStore is licensed under Mulan PSL v2.
set -Eeuo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../.." && pwd)"
project_name="${OMNISTORE_JUICEFS_PROJECT:-omnichunkstore-juicefs-demo}"
runtime_compose="$repo_root/deploy/docker/compose/runtime.yml"
juicefs_compose="$repo_root/deploy/docker/compose/juicefs.yml"

# The demo defaults to the documented 8-PG, three-replica layout. Each PG
# owns a rolling log, so 16 GiB leaves room for SPDK metadata and all replicas
# to become active; callers can still override this value.
export OMNISTORE_OSD_DISK_SIZE="${OMNISTORE_JUICEFS_OSD_DISK_SIZE:-16G}"

source "$script_dir/prepare.sh"
prepare_juicefs_checkout

compose=(docker compose -p "$project_name" -f "$runtime_compose" -f "$juicefs_compose")

ensure_volume() {
    local volume_name="$1"
    if ! docker volume inspect "$volume_name" >/dev/null 2>&1; then
        echo "[juicefs] creating shared cache volume $volume_name"
        docker volume create "$volume_name" >/dev/null
    fi
}

ensure_volume "${OMNISTORE_JUICEFS_DEPS_VOLUME:-omnistorage_omnistore-deps}"
ensure_volume "${OMNISTORE_JUICEFS_GO_BUILD_CACHE_VOLUME:-omnistorage_go-build-cache}"
ensure_volume "${OMNISTORE_JUICEFS_GO_MOD_CACHE_VOLUME:-omnistorage_go-mod-cache}"

echo "[juicefs] validating demo Compose configuration"
"${compose[@]}" config --quiet

echo "[juicefs] building JuiceFS demo image"
"${compose[@]}" build juicefs-client

echo "[juicefs] building OmniChunkStore binaries"
"${compose[@]}" run --rm --no-deps omnistore-build

echo "[juicefs] starting the local filesystem demo"
"${compose[@]}" up --no-build -d juicefs-client

client_container=""
for attempt in $(seq 1 90); do
    client_container="$("${compose[@]}" ps -q juicefs-client 2>/dev/null || true)"
    if [[ -n "$client_container" ]]; then
        health="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$client_container" 2>/dev/null || true)"
        if [[ "$health" == healthy ]]; then
            break
        fi
        if [[ "$health" == exited || "$health" == dead ]]; then
            echo "[juicefs] JuiceFS client stopped unexpectedly" >&2
            "${compose[@]}" logs --tail=100 juicefs-client >&2 || true
            exit 1
        fi
    fi
    sleep 1
done

if [[ -z "$client_container" ]] || [[ "$(docker inspect --format '{{.State.Health.Status}}' "$client_container" 2>/dev/null || true)" != healthy ]]; then
    echo "[juicefs] JuiceFS client did not become ready" >&2
    "${compose[@]} ps" >&2 || true
    "${compose[@]}" logs --tail=100 juicefs-client juicefs-pool-init >&2 || true
    exit 1
fi

printf '\nJuiceFS demo is ready.\n\n'
printf 'Enter the filesystem container:\n  %s exec juicefs-client bash\n\n' "${compose[*]}"
printf 'Filesystem path inside the container:\n  /mnt/juicefs\n\n'
printf 'The demo keeps its data in Docker volumes. Stop it with:\n  %s down\n' "${compose[*]}"
