#!/usr/bin/env bash
set -Eeuo pipefail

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
    echo "[robustness] disconnect ${service} from ${network} for ${duration}s"
    docker network disconnect "$network" "$container"
    sleep "$duration"
    # OSD endpoints and live peer connections refer to the pre-fault address.
    docker network connect --ip "$ip" --alias "$service" "$network" "$container"
    echo "[robustness] network restored for ${service}"
}
