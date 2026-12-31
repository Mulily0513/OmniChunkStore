#!/usr/bin/env bash
set -Eeuo pipefail

probe_tcp_fault_endpoints() {
    local observer=$1 expected=$2 endpoints=$3 address port observed
    while read -r address port; do
        observed=$(docker exec "$observer" bash -c '
            command -v nc >/dev/null || exit 127
            if nc -z -w 1 "$1" "$2"; then
                echo reachable
            else
                [[ $? == 1 ]] || exit 2
                echo unreachable
            fi
        ' robustness "$address" "$port") || return 1
        printf 'expected=%s observed=%s address=%s port=%s\n' "$expected" "$observed" "$address" "$port" \
            >>"$result_dir/network-probe.log"
        if [[ "$observed" != "$expected" ]]; then
            echo "[robustness] $address:$port expected $expected, observed $observed" >&2
            return 1
        fi
    done <<<"$endpoints"
}

fault_network_isolate() {
    local service="${1:-omnistore-osd-1}"
    local duration="${2:-10}"
    local container network ip
    container="$("${compose[@]}" ps -q "$service")"
    [[ -n "$container" ]] || { echo "[robustness] no container for $service" >&2; return 1; }
    network="$(docker inspect --format '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{"\n"}}{{end}}' "$container" | head -n 1)"
    [[ -n "$network" ]] || { echo "[robustness] no network for $service" >&2; return 1; }
    ip="$(docker inspect --format "{{with index .NetworkSettings.Networks \"$network\"}}{{.IPAddress}}{{end}}" "$container")"
    [[ -n "$ip" ]] || { echo "[robustness] no IP for $service" >&2; return 1; }
    local monitor_host=${OMNISTORE_TEST_MONITOR_HOST:-omnistore-monitor-1}
    local observer endpoints
    observer=$("${compose[@]}" ps -q "$monitor_host")
    [[ -n "$observer" ]]
    docker exec "$observer" bash -ec '
        root=/workspace/OmniChunkStore
        config=$(mktemp)
        trap "rm -f -- \"\$config\"" EXIT
        sed "s#\"mon_rpc_address\": \"[^\"]*\"#\"mon_rpc_address\": \"$1\"#" \
            "$root/deploy/docker/config/examples/docker/omnistore-client.json" >"$config"
        "$root/build/bin/omnistorectl" --config="$config" osd list --output json
    ' robustness "$monitor_host" >"$result_dir/network-osd-map.json"
    endpoints=$(jq -er --argjson osd "$target_osd" --arg ip "$ip" '
        [.osds[] | select(.osdid == $osd and .isup and .isin) |
        .sharded_ports[] | .endpoints[] | select(.transport == 1)] |
        select(length > 0 and all(.[]; .address == $ip and .port > 0)) |
        .[] | [.address, .port] | @tsv
    ' "$result_dir/network-osd-map.json")
    probe_tcp_fault_endpoints "$observer" reachable "$endpoints"
    echo "[robustness] disconnect ${service} from ${network} for ${duration}s"
    docker network disconnect "$network" "$container"
    local connected
    connected=$(docker inspect --format "{{with index .NetworkSettings.Networks \"$network\"}}yes{{end}}" "$container")
    [[ -z "$connected" ]]
    local status=0
    if probe_tcp_fault_endpoints "$observer" unreachable "$endpoints"; then
        mark_phase fault-active "target detached from $network and advertised TCP data endpoints unreachable from $monitor_host" || status=1
        sleep "$duration" || status=1
        if ! wait_for_fault_mutation_samples; then
            failure_phase=workload_not_effective
            status=1
        fi
        mark_phase restart-started || status=1
    else
        status=1
    fi
    # OSD endpoints and live peer connections refer to the pre-fault address.
    docker network connect --ip "$ip" --alias "$service" "$network" "$container"
    local restored
    restored=$(docker inspect --format "{{with index .NetworkSettings.Networks \"$network\"}}{{.IPAddress}}{{end}}" "$container")
    [[ "$restored" == "$ip" ]]
    local deadline=$((SECONDS + 10))
    until probe_tcp_fault_endpoints "$observer" reachable "$endpoints"; do
        if (( SECONDS >= deadline )); then
            echo "[robustness] restored network did not restore the TCP data path" >&2
            return 1
        fi
        sleep 1
    done
    echo "[robustness] network restored for ${service}"
    return "$status"
}
