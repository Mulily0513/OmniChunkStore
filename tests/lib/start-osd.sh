#!/usr/bin/env bash
set -euo pipefail

node=$1
repo=/workspace/OmniChunkStore
export OMNISTORE_OSD_DISK_SIZE=${OMNISTORE_OSD_DISK_SIZE:-8G}
config="$repo/tests/infrastructure/common/config/omnistore-test-cluster"
exec bash "$repo/deploy/docker/start-osd.sh" "$config/omnistore-osd-$node.json" "$config/omnistore-client.json"
