#!/usr/bin/env bash
# SPDX-License-Identifier: MulanPSL-2.0
set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
project="omnistore-config-failover-$$"
results="${OMNISTORE_TEST_RESULTS_DIR:-$repo/tests/results}"
mkdir -p "$results"
logs="$(mktemp -d "$results/config-monitor-failover.XXXXXX")"
echo "Monitor failover logs: $logs"
compose=(docker compose -p "$project"
    -f "$repo/deploy/docker/compose/runtime.yml"
    -f "$repo/tests/infrastructure/common/compose/omnistore-test-cluster.yml")
export OMNISTORAGE_PLATFORM=linux/amd64
reconnect_leader() {
    docker network connect --ip "$isolated_ip" --alias "$leader" "$isolated_network" "$isolated_container"
    isolated_container=
}
cleanup() {
    if [[ -n "${isolated_container:-}" ]]; then
        reconnect_leader || true
    fi
    if [[ -n "${paused_leader:-}" ]]; then
        "${compose[@]}" unpause "$paused_leader" >/dev/null 2>&1 || true
    fi
    "${compose[@]}" logs --no-color >"$logs/compose.log" 2>&1 || true
    "${compose[@]}" down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

nodes=(omnistore-monitor-1 omnistore-monitor-2 omnistore-monitor-3)
"${compose[@]}" up -d --no-deps "${nodes[@]}"
call() {
    local node="$1"
    shift
    "${compose[@]}" exec -T "$node" /workspace/OmniChunkStore/build/bin/omnistorectl \
        --monitor "$node" --timeout 1s "$@" </dev/null
}
call_local() {
    local node="$1"
    shift
    "${compose[@]}" exec -T "$node" /workspace/OmniChunkStore/build/bin/omnistorectl \
        --monitor 127.0.0.1 --timeout 1s "$@" </dev/null
}
find_leader() {
    local node attempt
    for ((attempt=0; attempt<40; attempt++)); do
        for node in "$@"; do
            if call "$node" config dump >"$logs/dump.json" 2>/dev/null; then
                echo "$node"
                return
            fi
        done
        sleep 0.25
    done
    return 1
}

leader="$(find_leader "${nodes[@]}")"
revision="$(call "$leader" config apply --set global/slow_io_warn_us=42000 --set monitor/log_level=warn | jq -er .revision)"
if call "$leader" config apply --set global/slow_io_warn_us=43000 --set osd/msg_tcp_max_in_flight=0; then
    echo "invalid batch was accepted" >&2
    exit 1
fi
call "$leader" config dump >"$logs/before.json"
jq -e --argjson revision "$revision" '
    .revision == $revision and .values["global/slow_io_warn_us"] == "42000"
' "$logs/before.json" >/dev/null

if [[ "${OMNISTORE_TEST_PAUSE_LEADER:-0}" == 1 ]]; then
    "${compose[@]}" pause "$leader"
    paused_leader="$leader"
elif [[ "${OMNISTORE_TEST_ISOLATE_LEADER:-0}" == 1 ]]; then
    isolated_container="$("${compose[@]}" ps -q "$leader")"
    isolated_network="${project}_omnistore-net"
    isolated_ip="$(docker inspect -f "{{(index .NetworkSettings.Networks \"$isolated_network\").IPAddress}}" "$isolated_container")"
    docker network disconnect "$isolated_network" "$isolated_container"
else
    killed_container=$("${compose[@]}" ps -q "$leader")
    test -n "$killed_container"
    "${compose[@]}" kill -s SIGKILL "$leader"
    test "$(docker inspect -f '{{.State.Running}} {{.State.ExitCode}}' "$killed_container")" = 'false 137'
fi
remaining=()
for node in "${nodes[@]}"; do
    [[ "$node" == "$leader" ]] || remaining+=("$node")
done
successor="$(find_leader "${remaining[@]}")"
jq -e --argjson revision "$revision" '
  .revision == $revision and .values["global/slow_io_warn_us"] == "42000" and
  .values["monitor/log_level"] == "warn"
' "$logs/dump.json" >/dev/null
new_revision="$(call "$successor" config unset global slow_io_warn_us | jq -er .revision)"
(( new_revision > revision ))
call "$successor" config dump >"$logs/after.json"
jq -e --argjson revision "$new_revision" '
  .revision == $revision and (.values | has("global/slow_io_warn_us") | not)
' "$logs/after.json" >/dev/null
echo "CONFIG_MONITOR_FAILOVER_PASS $leader -> $successor"

if [[ -n "${isolated_container:-}" ]]; then
    if call_local "$leader" config apply --set global/slow_io_warn_us=44000; then
        echo "isolated old leader accepted a write" >&2
        exit 1
    fi
fi
if [[ -n "${paused_leader:-}" ]]; then
    "${compose[@]}" unpause "$paused_leader"
    paused_leader=
elif [[ -n "${isolated_container:-}" ]]; then
    reconnect_leader
else
    "${compose[@]}" start "$leader"
    test "$("${compose[@]}" ps -q "$leader")" = "$killed_container"
fi
verify_rejoined_quorum() {
    restored="$(find_leader "${nodes[@]}")"
    jq -e --argjson revision "$new_revision" '
        .revision == $revision and (.values | has("global/slow_io_warn_us") | not)
    ' "$logs/dump.json" >/dev/null
    echo "CONFIG_MONITOR_RESTORED_PASS $restored"
    "${compose[@]}" stop "$successor"
    rejoin_candidates=()
    for node in "${nodes[@]}"; do
        [[ "$node" == "$successor" ]] || rejoin_candidates+=("$node")
    done
    rejoined="$(find_leader "${rejoin_candidates[@]}")"
    jq -e --argjson revision "$new_revision" '
        .revision == $revision and (.values | has("global/slow_io_warn_us") | not)
    ' "$logs/dump.json" >/dev/null
    rejoined_revision="$(call "$rejoined" config apply --set global/slow_io_warn_us=45000 | jq -er .revision)"
    (( rejoined_revision > new_revision ))
    call "$rejoined" config dump >"$logs/rejoined.json"
    jq -e --argjson revision "$rejoined_revision" '
        .revision == $revision and .values["global/slow_io_warn_us"] == "45000"
    ' "$logs/rejoined.json" >/dev/null
    echo "CONFIG_MONITOR_REJOIN_PASS $rejoined"
}
verify_rejoined_quorum
