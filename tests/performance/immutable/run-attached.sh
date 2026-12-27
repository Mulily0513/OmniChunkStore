#!/usr/bin/env bash
set -euo pipefail

if [[ ${1:-} != --dedicated-test-pool || $# != 1 ]]; then
    printf 'Usage: bash %s --dedicated-test-pool (writes and deletes test chunks)\n' "$0" >&2
    exit 2
fi

: "${OMNISTORE_E2E_MONITORS:?Set the test cluster Monitor endpoints}"
: "${OMNISTORE_IMMUTABLE_PERF_POOL_ID:?Set the dedicated Immutable pool ID}"
: "${OMNISTORE_IMMUTABLE_PERF_RDMA_PORT:?Set the client RDMA port sysfs directory}"
if [[ ! $OMNISTORE_IMMUTABLE_PERF_POOL_ID =~ ^[1-9][0-9]*$ ]]; then
    printf 'Expected a positive test pool ID\n' >&2
    exit 2
fi
export CGO_ENABLED=1 OMNISTORE_E2E_DATA_TRANSPORT=rdma OMNISTORE_IMMUTABLE_PERF=1
export OMNISTORE_IMMUTABLE_PERF_MEMORY=1
export OMNISTORE_IMMUTABLE_PERF_OPS=${OMNISTORE_IMMUTABLE_PERF_OPS:-10000}
export OMNISTORE_IMMUTABLE_PERF_BATCH_OPS=${OMNISTORE_IMMUTABLE_PERF_BATCH_OPS:-64}
export OMNISTORE_IMMUTABLE_PERF_DATASET_MIB=${OMNISTORE_IMMUTABLE_PERF_DATASET_MIB:-64}
export OMNISTORE_IMMUTABLE_PERF_CONCURRENCY=${OMNISTORE_IMMUTABLE_PERF_CONCURRENCY:-8}
export OMNISTORE_IMMUTABLE_PERF_WARMUP=${OMNISTORE_IMMUTABLE_PERF_WARMUP:-2s}

repo=$(cd "$(dirname "$0")/../../.." && pwd)
cd "$repo/tests/integration/omnistore/sdk/go"
exec go test -mod=readonly -count=1 -tags 'integration omnistore_rdma' -v \
    -timeout "${OMNISTORE_IMMUTABLE_PERF_TIMEOUT:-30m}" \
    -run '^TestImmutablePerformanceMatrix$/^(read-4MiB-(sequential|random|hot-chunk)|write-4MiB-sequential-write-once)$' .
