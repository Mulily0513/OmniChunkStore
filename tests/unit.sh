#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

targets=(
    test_raft_core test_raft_log_trim test_itos test_md5 test_overload test_units
    test_varint test_pg_boundary test_immutable test_monitor_reconnect test_controlplane_view
    test_flush_batcher test_object_xattr test_object_destroy test_metric_handles test_blob_read
    test_buffer_pool test_dma_buffer_pool test_rdma_memory_pool test_tcp_server test_tcp_client
    test_protobuf_frame
)
if [[ ${1:-} == --targets ]]; then
    printf '%s\n' "${targets[@]}"
    exit 0
fi

make proto-check
for target in "${targets[@]}"; do
    echo "[unit] $target"
    "build/src/chunkserver/tests/$target"
done
go test ./cmd/omnistorectl
(cd src/monitor && go test ./...)
(cd sdk/go && go test ./...)
echo '[unit] passed'
