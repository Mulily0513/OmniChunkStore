#!/usr/bin/env bash
# Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
# Real SPDK negative test: an undersized iobuf pool must fail cleanly, not crash.
set -Eeuo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../.." && pwd)"
if [[ "${OMNISTORE_STARTUP_EXECUTE:-0}" != 1 ]]; then
    project="omnistorage-startup-$(date +%Y%m%d-%H%M%S)-$$"
    result_dir="$repo_root/tests/results/$project"
    mkdir -p "$result_dir"
    compose=(docker compose -p "$project"
        -f "$repo_root/deploy/docker/compose/runtime.yml"
        -f "$repo_root/tests/infrastructure/common/compose/build-cache.yml"
        -f "$repo_root/tests/infrastructure/common/compose/uring-build.yml")
    cleanup() { "${compose[@]}" down --volumes --remove-orphans; }
    trap cleanup EXIT
    bash "$repo_root/tests/lib/with-uring.sh" "${compose[@]}" run --rm -T --no-deps \
        -e OMNISTORE_STARTUP_EXECUTE=1 \
        -e OMNISTORE_CORE_ID=0 \
        -e "OMNISTORE_STARTUP_OCF=${OMNISTORE_STARTUP_OCF:-0}" \
        -e "OMNISTORE_STARTUP_BINARY=${OMNISTORE_STARTUP_BINARY:-/workspace/OmniChunkStore/build/bin/chunkserver}" \
        -e "OMNISTORE_STARTUP_RESULT_DIR=/workspace/OmniChunkStore/tests/results/$project" \
        build bash /workspace/OmniChunkStore/tests/robustness/fault/localstore-recovery.sh
    exit
fi

result_dir="${OMNISTORE_STARTUP_RESULT_DIR:?}"
binary="${OMNISTORE_STARTUP_BINARY:?}"
scratch="$(mktemp -d /tmp/omnistore-startup.XXXXXXXX)"
trap 'rm -rf -- "$scratch"' EXIT
# Never fill the host disk or touch an existing OSD: this device is sparse and
# confined to the temporary container. Disable cores to avoid huge dump files.
ulimit -c 0
mkdir -p "$scratch/osd"
printf '%s\n' "$scratch/device" > "$scratch/osd/disk"
truncate -s 1G "$scratch/device"
fixture="$repo_root/tests/infrastructure/common/config/omnistore-test-cluster/omnistore-osd-1.json"
jq --arg local_dir "$scratch/osd" --arg data_dir "$scratch" \
    '.osd_local_dir=$local_dir | .osd_data_dir=$data_dir |
     .osd_management_address="127.0.0.1:19300" | .log_level="info" | .log_components=["blob_log"] |
     .osd_iobuf_small_pool_count=2048 | .osd_iobuf_large_pool_count=256' \
    "$fixture" > "$scratch/config.json"
timeout 90 "$binary" -C "$scratch/config.json" --mkfs -S 2 -N 0 \
    > "$result_dir/mkfs.log" 2>&1
# Eight is accepted by SPDK's option validation but cannot populate even one
# bdev large-buffer cache (16). Exercise actual BlobStore load failure/cleanup.
jq '.osd_iobuf_large_pool_count=8' "$scratch/config.json" > "$scratch/low-pool.json"
set +e
timeout 60 "$binary" -C "$scratch/low-pool.json" -N 0 \
    > "$result_dir/low-pool.log" 2>&1
status=$?
set -e
printf '%s\n' "$status" > "$result_dir/exit-code.txt"
if [[ "$status" != 244 ]] ||
   ! grep -q "Failed to populate.*iobuf large buffer cache" "$result_dir/low-pool.log" ||
   ! grep -q "blobstore load failed" "$result_dir/low-pool.log"; then
    echo "[startup] failed: expected clean ENOMEM (244), got $status" >&2
    tail -n 50 "$result_dir/low-pool.log" >&2
    exit 1
fi
# Reopen the same formatted device after failure. There is intentionally no
# Monitor cluster in this test; SIGINT stops the unassigned OSD after load.
set +e
timeout --preserve-status -s INT -k 10 8 "$binary" -C "$scratch/config.json" -N 0 \
    > "$result_dir/reopen.log" 2>&1
status=$?
set -e
if [[ "$status" != 0 ]] ||
   [[ "$(grep -c 'blobstore load success' "$result_dir/reopen.log")" != 2 ]]; then
    echo "[startup] failed: reopening two shards after ENOMEM, status=$status" >&2
    tail -n 50 "$result_dir/reopen.log" >&2
    exit 1
fi
echo '[startup] passed: two-reactor mkfs, real iobuf exhaustion, clean ENOMEM exit, same-device reopen'

if [[ "${OMNISTORE_STARTUP_OCF:-0}" == 1 ]]; then
    # Reproduce the real OCF + fixed buffer-pool reservation failure without
    # touching the two-shard device above or creating a multi-GB core dump.
    mkdir -p "$scratch/cache-osd"
    truncate -s 1G "$scratch/cache-device"
    printf '%s\n' "$scratch/cache-device" > "$scratch/cache-osd/disk"
    jq --arg local_dir "$scratch/cache-osd" \
        '.osd_local_dir=$local_dir | .osd_mem_size_mb=2048 | .bdev_cache_mb=512' \
        "$scratch/config.json" > "$scratch/cache-low-memory.json"
    set +e
    timeout 60 "$binary" -C "$scratch/cache-low-memory.json" --mkfs -S 1 -N 0 \
        > "$result_dir/cache-low-memory.log" 2>&1
    status=$?
    set -e
    printf '%s\n' "$status" > "$result_dir/cache-low-memory-exit-code.txt"
    if [[ "$status" != 244 ]] ||
       ! grep -q 'create buffer pool.*failed' "$result_dir/cache-low-memory.log" ||
       grep -q 'spdk_thread_exit() was not called' "$result_dir/cache-low-memory.log"; then
        echo "[startup] failed: expected buffer pool ENOMEM (244), got $status" >&2
        tail -n 50 "$result_dir/cache-low-memory.log" >&2
        exit 1
    fi
    jq '.bdev_cache_mb=0' "$scratch/cache-low-memory.json" > "$scratch/cache-disabled.json"
    timeout 90 "$binary" -C "$scratch/cache-disabled.json" --mkfs -S 1 -N 0 \
        > "$result_dir/cache-disabled-mkfs.log" 2>&1
    echo '[startup] passed: OCF memory pressure fails cleanly; same device formats with cache disabled'
fi

# Run native LogStore and KV recovery against a separate, disposable io_uring bdev.
bash "$repo_root/tests/integration/localstore/smoke.sh" fault > "$result_dir/localstore-smoke-fault.log" 2>&1
truncate -s 256M "$scratch/logstore"
jq -n --arg path "$scratch/logstore" '{subsystems:[{subsystem:"bdev",config:[
    {method:"bdev_uring_create",params:{name:"LogTest",filename:$path,block_size:512}},
    {method:"bdev_error_create",params:{base_name:"LogTest"}}
]}]}' > "$scratch/logstore.json"
run_localstore() {
    timeout 60 "$repo_root/build/tests/logstore_test" --no-huge -s 2048 \
        -m "[${OMNISTORE_CORE_ID:-0}]" --json "$scratch/logstore.json"
}
run_localstore > "$result_dir/logstore.log" 2>&1
status=0
LOGSTORE_TEST_PHASE=crash run_localstore > "$result_dir/logstore-crash.log" 2>&1 || status=$?
[[ "$status" == 42 ]]
LOGSTORE_TEST_PHASE=recover run_localstore > "$result_dir/logstore-recover.log" 2>&1
LOGSTORE_TEST_PHASE=trim-fault run_localstore > "$result_dir/logstore-trim-fault.log" 2>&1
LOGSTORE_TEST_PHASE=kv-write run_localstore > "$result_dir/kv-write.log" 2>&1
LOGSTORE_TEST_PHASE=kv-read run_localstore > "$result_dir/kv-read.log" 2>&1
echo "[localstore] LogStore fault injection and KV checkpoint restart passed"
run_immutable() {
    timeout 60 "$repo_root/build/src/chunkserver/tests/test_immutable" --no-huge -s 2048 \
        -m "[${OMNISTORE_CORE_ID:-0}]" --json "$scratch/logstore.json"
}
status=0
OMNI_IMMUTABLE_TEST_CRASH_AFTER_SEAL=1 run_immutable > "$result_dir/immutable-write-once.log" 2>&1 || status=$?
[[ "$status" == 42 ]]
status=0
OMNI_IMMUTABLE_TEST_RESTORE=1 OMNI_IMMUTABLE_TEST_CRASH_AFTER_MIGRATION=1 run_immutable \
    > "$result_dir/immutable-restore.log" 2>&1 || status=$?
[[ "$status" == 42 ]]
status=0
OMNI_IMMUTABLE_TEST_RESTORE=1 OMNI_IMMUTABLE_TEST_RESTORE_MIGRATION=1 OMNI_IMMUTABLE_TEST_CRASH_AFTER_RETIREMENT=1 \
    run_immutable > "$result_dir/immutable-migration-restore.log" 2>&1 || status=$?
[[ "$status" == 42 ]]
status=0
OMNI_IMMUTABLE_TEST_RESTORE=1 OMNI_IMMUTABLE_TEST_RESTORE_MIGRATION=1 OMNI_IMMUTABLE_TEST_RESTORE_RETIREMENT=1 \
    run_immutable > "$result_dir/immutable-retirement-restore.log" 2>&1 || status=$?
[[ "$status" == 42 ]]
status=0
OMNI_IMMUTABLE_TEST_RESTORE=1 OMNI_IMMUTABLE_TEST_RESTORE_MIGRATION=1 OMNI_IMMUTABLE_TEST_RESTORE_ACTIVATION=1 \
    OMNI_IMMUTABLE_TEST_CRASH_AFTER_REPAIR=1 run_immutable > "$result_dir/immutable-migration-repair.log" 2>&1 || status=$?
[[ "$status" == 42 ]]
OMNI_IMMUTABLE_TEST_RESTORE=1 OMNI_IMMUTABLE_TEST_RESTORE_MIGRATION=1 OMNI_IMMUTABLE_TEST_RESTORE_ACTIVATION=1 \
    run_immutable > "$result_dir/immutable-activation-restore.log" 2>&1
echo "[localstore] Immutable Write Once and placement migration crash recovery through target repair passed"
