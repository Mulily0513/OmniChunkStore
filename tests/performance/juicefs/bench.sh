#!/usr/bin/env bash
# Copyright (c) 2026 OmniStorage contributors.
# omnistore is licensed under Mulan PSL v2.
set -Eeuo pipefail

metadata_url="${JFS_METADATA_URL:?JFS_METADATA_URL is required}"
endpoint="${OMNISTORE_JUICEFS_ENDPOINT:?OMNISTORE_JUICEFS_ENDPOINT is required}"
storage="${OMNISTORE_PERF_STORAGE:-omnistore}"
volume_name="${OMNISTORE_PERF_VOLUME_NAME:-omnistore-performance}"
mount_dir="${OMNISTORE_PERF_MOUNT_DIR:-/mnt/jfs}"
cache_dir="${OMNISTORE_PERF_CACHE_DIR:-/var/cache/juicefs}"
cache_size="${OMNISTORE_PERF_CACHE_SIZE:-0}"
bench_timeout_sec="${OMNISTORE_PERF_TIMEOUT_SEC:-300}"
success_marker="${OMNISTORE_PERF_SUCCESS_MARKER:-}"
juicefs_bin="/tmp/juicefs-performance"

if [[ ! "$bench_timeout_sec" =~ ^[1-9][0-9]*$ ]]; then
    echo "OMNISTORE_PERF_TIMEOUT_SEC must be a positive integer" >&2
    exit 1
fi
if [[ -n "$success_marker" ]]; then
    rm -f -- "$success_marker"
fi

cleanup() {
    set +e
    if command -v mountpoint >/dev/null 2>&1 && mountpoint -q "$mount_dir"; then
        "$juicefs_bin" umount "$mount_dir" >/tmp/juicefs-umount.log 2>&1 || \
            fusermount3 -u "$mount_dir" >/tmp/fusermount-umount.log 2>&1 || true
    fi
    rm -rf -- "$mount_dir"/__juicefs_benchmark_*
}
trap cleanup EXIT

mkdir -p "$mount_dir" "$cache_dir"
echo "[performance] building JuiceFS benchmark binary"
if [[ -n "${OMNISTORE_PERF_JUICEFS_BUILD_TAGS:-}" ]]; then
    go build -tags "$OMNISTORE_PERF_JUICEFS_BUILD_TAGS" -o "$juicefs_bin" .
else
    go build -o "$juicefs_bin" .
fi

echo "[performance] formatting a fresh JuiceFS volume"
format_args=(
    format
    --storage "$storage"
    --bucket "$endpoint"
    --block-size "${OMNISTORE_PERF_FORMAT_BLOCK_SIZE:-4M}"
    --trash-days 0
)
if [[ -n "${OMNISTORE_PERF_ACCESS_KEY:-}" ]]; then
    format_args+=(--access-key "$OMNISTORE_PERF_ACCESS_KEY")
fi
if [[ -n "${OMNISTORE_PERF_SECRET_KEY:-}" ]]; then
    format_args+=(--secret-key "$OMNISTORE_PERF_SECRET_KEY")
fi
"$juicefs_bin" "${format_args[@]}" "$metadata_url" "$volume_name"

echo "[performance] mounting $volume_name at $mount_dir"
"$juicefs_bin" mount \
    --background \
    --no-usage-report \
    --cache-size "$cache_size" \
    --cache-dir "$cache_dir" \
    "$metadata_url" "$mount_dir"

mounted=false
for attempt in $(seq 1 60); do
    if mountpoint -q "$mount_dir"; then
        mounted=true
        break
    fi
    sleep 1
done
if [[ "$mounted" != true ]]; then
    echo "[performance] JuiceFS mount did not become ready" >&2
    exit 1
fi

echo "[performance] running JuiceFS bench"
echo "[performance] threads=${OMNISTORE_PERF_THREADS:-4} big=${OMNISTORE_PERF_BIG_FILE_SIZE:-64M} small=${OMNISTORE_PERF_SMALL_FILE_SIZE:-128K} small_count=${OMNISTORE_PERF_SMALL_FILE_COUNT:-100} bench_block=${OMNISTORE_PERF_BENCH_BLOCK_SIZE:-1M} cache_size=${cache_size} timeout=${bench_timeout_sec}s"
SKIP_DROP_CACHES=true timeout --foreground "${bench_timeout_sec}s" "$juicefs_bin" bench "$mount_dir" \
    --block-size "${OMNISTORE_PERF_BENCH_BLOCK_SIZE:-1M}" \
    --big-file-size "${OMNISTORE_PERF_BIG_FILE_SIZE:-64M}" \
    --small-file-size "${OMNISTORE_PERF_SMALL_FILE_SIZE:-128K}" \
    --small-file-count "${OMNISTORE_PERF_SMALL_FILE_COUNT:-100}" \
    --threads "${OMNISTORE_PERF_THREADS:-4}"

echo "[performance] JuiceFS bench passed"
if [[ -n "$success_marker" ]]; then
    : >"$success_marker"
fi
