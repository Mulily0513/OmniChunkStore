#!/usr/bin/env bash
set -euo pipefail

scenario="${1:?usage: with-cluster.sh SCENARIO [ARG ...]}"
shift
cd /lab
source /lab/prepare-guest.sh
bash /lab/cluster.sh &
cluster_pid=$!
cleanup() {
    kill -TERM "$cluster_pid" 2>/dev/null || true
    wait "$cluster_pid" 2>/dev/null || true
}
trap cleanup EXIT
for attempt in {1..240}; do
    [[ ! -s /lab/pool-id ]] || break
    kill -0 "$cluster_pid"
    sleep 1
done
test -s /lab/pool-id
"$scenario" "$@"
