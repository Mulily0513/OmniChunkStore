#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

targets=(
    test_raft_core test_snapshot_size test_raft_log_trim test_log_buffer_exhaustion test_itos test_md5 test_overload test_units
    test_varint test_pg_boundary test_immutable test_controlplane_view
    test_flush_batcher test_object_xattr test_object_destroy test_metric_handles test_blob_read
    test_buffer_pool test_dma_buffer_pool test_rdma_memory_pool test_rdma_client_busy_list test_tcp_server test_tcp_client
    test_protobuf_frame test_connect_cache test_runtime_lifecycle
)
if [[ ${1:-} == --targets ]]; then
    printf '%s\n' "${targets[@]}"
    exit 0
fi

build_dir=${BUILD_DIR:-build}
module=${1:-all}
if [[ "$module" != all && "$module" != protocol && "$module" != go ]]; then
    case "$module" in
        runtime) library=omnistore_runtime; targets=(test_itos test_md5 test_overload test_units test_varint test_metric_handles test_buffer_pool test_dma_buffer_pool test_runtime_lifecycle) ;;
        transport) library=omnistore_transport; targets=(test_rdma_memory_pool test_rdma_client_busy_list test_tcp_server test_tcp_client test_protobuf_frame test_connect_cache) ;;
        localstore) library=omnistore_localstore; targets=(test_flush_batcher test_object_xattr test_object_destroy test_blob_read) ;;
        pg) library=omnistore_pg; targets=(test_raft_core test_snapshot_size test_raft_log_trim test_log_buffer_exhaustion test_pg_boundary test_immutable) ;;
        service) library=omnistore_service; targets=(test_controlplane_view) ;;
        *) echo "Unknown ChunkServer module: $module" >&2; exit 2 ;;
    esac
    cmake --build "$build_dir" --target "$library" "${targets[@]}"
fi

failed=()
run_check() {
    local name="$1"; shift
    echo "[unit] $name"
    "$@" || failed+=("$name")
}

if [[ "$module" == all || "$module" == protocol ]]; then
    run_check protocol make proto-check
    run_check module-boundaries python3 tests/check-chunkserver-boundaries.py
fi
if [[ "$module" != protocol && "$module" != go ]]; then
    for target in "${targets[@]}"; do
        run_check "$target" "$build_dir/src/chunkserver/tests/$target"
    done
fi
if [[ "$module" == all || "$module" == go ]]; then
    run_check go-cli go test ./cmd/omnistorectl
    run_check go-monitor bash -c 'cd src/monitor && go test ./...'
    run_check go-sdk bash -c 'cd sdk/go && go test ./...'
    run_check go-robustness bash -c 'cd tests/robustness && go test ./...'
fi
if (( ${#failed[@]} )); then
    echo "[unit] failed: ${failed[*]}" >&2
    exit 1
fi
echo '[unit] passed'
