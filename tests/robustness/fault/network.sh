#!/usr/bin/env bash
set -Eeuo pipefail

fault_network_isolate() {
    local service="${1:-omnistore-osd-1}"
    local duration="${2:-10}"
    local container network
    container="$("${compose[@]}" ps -q "$service")"
    [[ -n "$container" ]] || { echo "[robustness] no container for $service" >&2; return 1; }
    network="$(docker inspect --format '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{"\n"}}{{end}}' "$container" | head -n 1)"
    [[ -n "$network" ]] || { echo "[robustness] no network for $service" >&2; return 1; }
    echo "[robustness] disconnect ${service} from ${network} for ${duration}s"
    docker network disconnect "$network" "$container"
    sleep "$duration"
    docker network connect "$network" "$container"
    echo "[robustness] network restored for ${service}"
}
