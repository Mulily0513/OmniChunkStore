#!/usr/bin/env bash
set -euo pipefail

node=$1
repo=/workspace/OmniChunkStore
export OMNISTORE_OSD_DISK_SIZE=${OMNISTORE_OSD_DISK_SIZE:-8G}
config="$repo/tests/infrastructure/common/config/omnistore-test-cluster"
osd_config="$config/omnistore-osd-$node.json"
if [[ "${OMNISTORE_TEST_RAFT_DEFAULT_TIMERS:-0}" == 1 ]]; then
    runtime_config=$(mktemp --suffix=.json)
    jq 'del(.raft_heartbeat_period_time_msec, .raft_lease_time_msec, .raft_election_timeout_msec)' \
        "$osd_config" >"$runtime_config"
    osd_config=$runtime_config
fi
exec bash "$repo/deploy/docker/start-osd.sh" "$osd_config" "$config/omnistore-client.json"
