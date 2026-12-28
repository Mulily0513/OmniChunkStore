#!/usr/bin/env bash
# Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
set -Eeuo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../../../../" && pwd)"

if [[ "${OMNISTORE_IMMUTABLE_CAPACITY_EXECUTE:-0}" != "1" ]]; then
    export OMNISTORE_IMMUTABLE_CAPACITY_EXECUTE=1
    export OMNISTORE_TEST_SUITE=immutable-capacity
    export OMNISTORE_TEST_EXECUTE_SCRIPT="$script_dir/capacity.sh"
    export OMNISTORE_TEST_POOL_MODE=immutable
    export OMNISTORE_TEST_PG_COUNT=1
    export OMNISTORE_TEST_PG_SIZE=3
    # Logical device capacity, not a host/Docker disk-fill test. The device
    # file is sparse; only this temporary project's volumes are ever removed.
    export OMNISTORE_TEST_OSD_DISK_SIZE=1G
    exec "$repo_root/tests/lib/orchestrate.sh"
fi

result_dir="${OMNISTORE_TEST_RESULT_DIR:?test orchestrator required}"
compose=(docker compose -p "$OMNISTORE_COMPOSE_PROJECT" -f "$OMNISTORE_COMPOSE_FILE")
if [[ -n "${OMNISTORE_COMPOSE_EXTRA_FILES:-}" ]]; then
    read -r -a extra_files <<<"$OMNISTORE_COMPOSE_EXTRA_FILES"
    for file in "${extra_files[@]}"; do compose+=( -f "$file" ); done
fi
history="/workspace/OmniChunkStore/tests/results/$(basename "$result_dir")/capacity-acks.json"
run_phase() {
    "${compose[@]}" run --rm -T --no-deps --entrypoint bash \
        -e GOMODCACHE=/go/pkg/mod \
        -e "OMNISTORE_IMMUTABLE_CAPACITY_PHASE=$1" \
        -e "OMNISTORE_IMMUTABLE_CAPACITY_HISTORY=$history" \
        -e "OMNISTORE_SDK_CONNECTIONS_PER_OSD=${OMNISTORE_SDK_CONNECTIONS_PER_OSD:-}" \
        omnistore-client -lc \
        'cd /workspace/OmniChunkStore/tests/integration/omnistore/sdk/go; go test -v -count=1 -tags=integration -run "^TestDockerImmutableCapacity" ./...'
}
run_phase fill | tee "$result_dir/capacity-fill.log"
"${compose[@]}" logs --no-color omnistore-osd-1 omnistore-osd-2 omnistore-osd-3 >"$result_dir/capacity-osd.log"
if ! rg -q 'Unknown error -28|No space left on device' "$result_dir/capacity-osd.log"; then
    echo '[capacity] failed: no real OSD ENOSPC evidence' >&2
    exit 1
fi
"${compose[@]}" kill -s SIGKILL omnistore-osd-1 omnistore-osd-2 omnistore-osd-3
"${compose[@]}" start omnistore-osd-1 omnistore-osd-2 omnistore-osd-3
source "$repo_root/tests/lib/readiness.sh"
OMNISTORE_TEST_OSD_REQUIRE_TCP=1 wait_for_osd_ready 1 2 3
run_phase restart | tee "$result_dir/capacity-restart.log"
echo '[capacity] passed: real ENOSPC, safe rejection, all durable ACKs and tombstone survived crash'
