#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

targets=(
    test_raft_core test_raft_log_trim test_itos test_md5 test_overload test_units
    test_varint test_pg_boundary test_immutable test_monitor_reconnect test_controlplane_view
    test_flush_batcher test_object_xattr test_object_destroy test_metric_handles test_blob_read
    test_buffer_pool test_dma_buffer_pool test_rdma_memory_pool test_tcp_server test_tcp_client
    test_protobuf_frame test_connect_cache test_runtime_lifecycle
)
if [[ ${1:-} == --targets ]]; then
    printf '%s\n' "${targets[@]}"
    exit 0
fi

build_dir=${BUILD_DIR:-build}
module=${1:-}
if [[ -n "$module" ]]; then
    case "$module" in
        runtime) library=omnistore_runtime; targets=(test_itos test_md5 test_overload test_units test_varint test_metric_handles test_buffer_pool test_dma_buffer_pool test_runtime_lifecycle) ;;
        transport) library=omnistore_transport; targets=(test_rdma_memory_pool test_tcp_server test_tcp_client test_protobuf_frame test_connect_cache) ;;
        localstore) library=omnistore_localstore; targets=(test_flush_batcher test_object_xattr test_object_destroy test_blob_read) ;;
        pg) library=omnistore_pg; targets=(test_raft_core test_raft_log_trim test_pg_boundary test_immutable) ;;
        service) library=omnistore_service; targets=(test_monitor_reconnect test_controlplane_view) ;;
        *) echo "Unknown ChunkServer module: $module" >&2; exit 2 ;;
    esac
    cmake --build "$build_dir" --target "$library" "${targets[@]}"
else
    make proto-check
    python3 tests/check-chunkserver-boundaries.py
fi
for target in "${targets[@]}"; do
    echo "[unit] $target"
    "$build_dir/src/chunkserver/tests/$target"
done
if [[ -n "$module" ]]; then
    exit 0
fi
go test ./cmd/omnistorectl
(cd src/monitor && go test ./...)
(cd sdk/go && go test ./...)
echo '[unit] passed'
