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
profile_seconds="${OMNISTORE_PERF_PROFILE_SECONDS:-30}"
success_marker="${OMNISTORE_PERF_SUCCESS_MARKER:-}"
juicefs_bin="/tmp/juicefs-performance"
mount_pid=""
gateway_pid=""

if [[ ! "$bench_timeout_sec" =~ ^[1-9][0-9]*$ ]]; then
    echo "OMNISTORE_PERF_TIMEOUT_SEC must be a positive integer" >&2
    exit 1
fi
if [[ ! "$profile_seconds" =~ ^[1-9][0-9]*$ ]] || (( profile_seconds > 300 )); then
    echo "OMNISTORE_PERF_PROFILE_SECONDS must be between 1 and 300" >&2
    exit 1
fi
if [[ -n "$success_marker" ]]; then
    rm -f -- "$success_marker"
fi

cleanup() {
    set +e
    if [[ -n "$gateway_pid" ]]; then
        kill "$gateway_pid" 2>/dev/null
        wait "$gateway_pid" 2>/dev/null
    fi
    if command -v mountpoint >/dev/null 2>&1 && mountpoint -q "$mount_dir"; then
        "$juicefs_bin" umount "$mount_dir" >/tmp/juicefs-umount.log 2>&1 || \
            fusermount3 -u "$mount_dir" >/tmp/fusermount-umount.log 2>&1 || true
    fi
    if [[ -n "$mount_pid" ]]; then
        kill "$mount_pid" 2>/dev/null || true
        wait "$mount_pid" 2>/dev/null || true
    fi
    rm -rf -- "$mount_dir"/__juicefs_benchmark_*
}
trap cleanup EXIT

mkdir -p "$mount_dir" "$cache_dir"
if [[ -n "${OMNISTORE_PERF_JUICEFS_BINARY:-}" ]]; then
    juicefs_bin="$OMNISTORE_PERF_JUICEFS_BINARY"
    [[ -x "$juicefs_bin" ]] || { echo "benchmark binary is not executable: $juicefs_bin" >&2; exit 1; }
    echo "[performance] frozen JuiceFS binary: $(sha256sum "$juicefs_bin")"
elif [[ -n "${OMNISTORE_PERF_JUICEFS_BUILD_TAGS:-}" ]]; then
    echo "[performance] building JuiceFS benchmark binary"
    go build -buildvcs=false -tags "$OMNISTORE_PERF_JUICEFS_BUILD_TAGS" -o "$juicefs_bin" .
else
    echo "[performance] building JuiceFS benchmark binary"
    go build -buildvcs=false -o "$juicefs_bin" .
fi
echo "[performance] benchmark binary: $(sha256sum "$juicefs_bin")"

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
mount_args=(mount
    --no-usage-report \
    --cache-size "$cache_size" \
    --cache-dir "$cache_dir")
sdk_metrics_addr=""
if [[ "${OMNISTORE_PERF_SDK_METRICS:-0}" == 1 ]]; then
    sdk_metrics_addr="127.0.0.1:9598"
    mount_args+=(--metrics "$sdk_metrics_addr")
fi
mount_args+=("$metadata_url" "$mount_dir")
if [[ "${OMNISTORE_PERF_PROFILE:-0}" == 1 || -n "$sdk_metrics_addr" ]]; then
    # Avoid sampling a daemon supervisor with the same command line as the
    # FUSE worker. Diagnostic mode keeps exactly one foreground mount worker.
    JFS_SUPERVISOR=test \
        "$juicefs_bin" "${mount_args[@]}" >/tmp/juicefs-profile-mount.log 2>&1 &
    mount_pid=$!
else
    "$juicefs_bin" mount --background "${mount_args[@]:1}"
fi

mounted=false
for attempt in $(seq 1 60); do
    # /mnt/jfs is already a Docker volume mount before JuiceFS starts.
    # mountpoint alone therefore reports a false-ready state in foreground
    # diagnostics. Require the actual FUSE filesystem, not the underlying ext4.
    if findmnt -rn -o FSTYPE --mountpoint "$mount_dir" | grep -q '^fuse'; then
		mounted=true
        break
    fi
    sleep 1
done
if [[ "$mounted" != true ]]; then
    echo "[performance] JuiceFS mount did not become ready" >&2
    if [[ -n "$mount_pid" ]]; then
        diagnostic_dir="${OMNISTORE_PERF_PROFILE_DIR:?diagnostic output directory required}"
        mkdir -p "$diagnostic_dir"
        cp /tmp/juicefs-profile-mount.log "$diagnostic_dir/mount.log"
        tail -30 /tmp/juicefs-profile-mount.log >&2
    fi
    exit 1
fi

if [[ -n "$sdk_metrics_addr" ]]; then
    echo "[performance] diagnostic SDK metrics run; excluded from comparison baselines"
    sdk_metrics_dir="${OMNISTORE_PERF_PROFILE_DIR:?diagnostic output directory required}"
    mkdir -p "$sdk_metrics_dir"
    cp /tmp/juicefs-profile-mount.log "$sdk_metrics_dir/mount.log"
    if ! curl --fail --silent --show-error --max-time 5 "http://$sdk_metrics_addr/metrics" \
        -o "$sdk_metrics_dir/sdk-before.prom"; then
        tail -30 /tmp/juicefs-profile-mount.log >&2
        exit 1
    fi
fi

# Diagnostic runs only: use JuiceFS's existing Go debug agent, without
# instrumenting its filesystem code or contaminating comparison baselines.
profile_pid=""
if [[ "${OMNISTORE_PERF_PROFILE:-0}" == 1 ]]; then
    echo "[performance] diagnostic run: profile overhead; excluded from comparison baselines"
    profile_dir="${OMNISTORE_PERF_PROFILE_DIR:?profile output directory is required}"
    mkdir -p "$profile_dir"
    # JFS_SUPERVISOR=test is JuiceFS's existing single-worker test mode;
    # there is no watchdog process sharing this command line.
    profile_url=""
    for attempt in $(seq 1 10); do
        for port in $(seq 6060 6099); do
            candidate="http://127.0.0.1:${port}/debug/pprof"
            cmdline="$(curl --fail --silent --max-time 1 "$candidate/cmdline" | tr '\0' ' ' || true)"
            if [[ "$cmdline" == *"$mount_dir"* ]]; then
                profile_url="$candidate"
                printf '%s\n' "$cmdline" > "$profile_dir/cmdline.txt"
                break
            fi
        done
        [[ -n "$profile_url" ]] && break
        sleep 1
    done
    if [[ -z "$profile_url" ]]; then
        echo "[performance] mount pprof agent not found" >&2
        cp /tmp/juicefs-profile-mount.log "$profile_dir/mount.log"
        tail -30 /tmp/juicefs-profile-mount.log >&2
        exit 1
    fi
    echo "[performance] diagnostic profiles from $profile_url"
    curl --fail --silent --show-error "$profile_url/allocs" -o "$profile_dir/allocs-before.pb.gz"
    echo "[performance] CPU profile duration=${profile_seconds}s"
    curl --fail --silent --show-error "$profile_url/profile?seconds=$profile_seconds" \
        -o "$profile_dir/cpu.pb.gz" &
    profile_pid=$!
fi

echo "[performance] running JuiceFS bench"
echo "[performance] threads=${OMNISTORE_PERF_THREADS:-4} big=${OMNISTORE_PERF_BIG_FILE_SIZE:-64M} small=${OMNISTORE_PERF_SMALL_FILE_SIZE:-128K} small_count=${OMNISTORE_PERF_SMALL_FILE_COUNT:-100} bench_block=${OMNISTORE_PERF_BENCH_BLOCK_SIZE:-1M} cache_size=${cache_size} timeout=${bench_timeout_sec}s"
SKIP_DROP_CACHES=true timeout --foreground "${bench_timeout_sec}s" "$juicefs_bin" bench "$mount_dir" \
    --block-size "${OMNISTORE_PERF_BENCH_BLOCK_SIZE:-1M}" \
    --big-file-size "${OMNISTORE_PERF_BIG_FILE_SIZE:-64M}" \
    --small-file-size "${OMNISTORE_PERF_SMALL_FILE_SIZE:-128K}" \
    --small-file-count "${OMNISTORE_PERF_SMALL_FILE_COUNT:-100}" \
    --threads "${OMNISTORE_PERF_THREADS:-4}"

if [[ -n "$profile_pid" ]]; then
    wait "$profile_pid"
    curl --fail --silent --show-error "$profile_url/allocs" -o "$profile_dir/allocs-after.pb.gz"
    curl --fail --silent --show-error "$profile_url/heap" -o "$profile_dir/heap.pb.gz"
    # Diagnostic only: distinguish retained live objects from dead Go heap
    # awaiting collection. Never force GC in ordinary comparison runs.
    if [[ -n "$mount_pid" && -r "/proc/$mount_pid/status" ]]; then
        cp "/proc/$mount_pid/status" "$profile_dir/process-before-gc.txt"
    fi
    curl --fail --silent --show-error "$profile_url/heap?gc=1" -o "$profile_dir/heap-after-gc.pb.gz"
    curl --fail --silent --show-error "$profile_url/allocs" -o "$profile_dir/allocs-after-gc.pb.gz"
    if [[ -n "$mount_pid" && -r "/proc/$mount_pid/status" ]]; then
        cp "/proc/$mount_pid/status" "$profile_dir/process-after-gc.txt"
    fi
    go tool pprof -top "$profile_dir/cpu.pb.gz" > "$profile_dir/cpu-top.txt"
    go tool pprof -top -inuse_space "$profile_dir/heap.pb.gz" > "$profile_dir/heap-top.txt"
    go tool pprof -top -inuse_space "$profile_dir/heap-after-gc.pb.gz" > "$profile_dir/heap-after-gc-top.txt"
    go tool pprof -top -sample_index=alloc_space -base "$profile_dir/allocs-before.pb.gz" \
        "$profile_dir/allocs-after-gc.pb.gz" > "$profile_dir/allocs-top.txt"
fi

if [[ -n "$sdk_metrics_addr" ]]; then
    curl --fail --silent --show-error --max-time 5 "http://$sdk_metrics_addr/metrics" \
        -o "$sdk_metrics_dir/sdk-after.prom"
    # Reject an empty registry or a supervisor-only sample. The real mount
    # worker must have completed both reads and immutable puts.
    awk '/^juicefs_omnistore_sdk_requests_total.*result="ok"/ {
             if ($0 ~ /operation="native_read"/) read += $NF
             if ($0 ~ /operation="native_put"/) put += $NF
         }
         END { exit(read > 0 && put > 0 ? 0 : 1) }' "$sdk_metrics_dir/sdk-after.prom"
    grep -E '^juicefs_omnistore_sdk_request_size_bytes_(bucket|sum|count).*operation="native_(read|put)"' \
        "$sdk_metrics_dir/sdk-after.prom" > "$sdk_metrics_dir/sdk-request-sizes.prom"
fi

echo "[performance] JuiceFS FUSE bench passed"
"$juicefs_bin" umount "$mount_dir"
gateway_metadata_url=redis://juicefs-meta:6379/4
gateway_volume=juicefs-gateway-benchmark
gateway_url=http://127.0.0.1:9008
gateway_log="${OMNISTORE_PERF_PROFILE_DIR:?}/gateway.log"
mkdir -p "$(dirname "$gateway_log")"
"$juicefs_bin" "${format_args[@]}" "$gateway_metadata_url" "$gateway_volume"
export MINIO_ROOT_USER=benchmark MINIO_ROOT_PASSWORD=local-benchmark-password
"$juicefs_bin" gateway --no-usage-report --cache-size "$cache_size" \
    --cache-dir "$cache_dir" "$gateway_metadata_url" 127.0.0.1:9008 >"$gateway_log" 2>&1 &
gateway_pid=$!
gateway_ready=false
for ((attempt = 0; attempt < 60; attempt++)); do
    if curl -fsS --max-time 1 "$gateway_url/minio/health/ready" >/dev/null 2>&1; then
        gateway_ready=true
        break
    fi
    kill -0 "$gateway_pid" 2>/dev/null || break
    sleep 1
done
if [[ "$gateway_ready" != true ]]; then
    tail -30 "$gateway_log" >&2
    exit 1
fi

echo "[performance] running JuiceFS S3 Gateway objbench"
AWS_REGION=us-east-1 ACCESS_KEY="$MINIO_ROOT_USER" SECRET_KEY="$MINIO_ROOT_PASSWORD" \
    timeout --foreground "${bench_timeout_sec}s" "$juicefs_bin" objbench \
    --storage s3 --skip-functional-tests \
    --block-size "${OMNISTORE_PERF_BENCH_BLOCK_SIZE:-1M}" \
    --big-object-size "${OMNISTORE_PERF_BIG_FILE_SIZE:-64M}" \
    --small-object-size "${OMNISTORE_PERF_SMALL_FILE_SIZE:-128K}" \
    --small-objects "${OMNISTORE_PERF_SMALL_FILE_COUNT:-100}" \
    --threads "${OMNISTORE_PERF_THREADS:-4}" "$gateway_url/$gateway_volume"
echo "[performance] JuiceFS S3 Gateway objbench passed"
echo "[performance] JuiceFS bench passed"
if [[ -n "$success_marker" ]]; then
    : >"$success_marker"
fi
