#!/usr/bin/env sh
set -eu

pid="${1:?usage: $0 <pid[,pid...] or PERF_TARGET_KIND=thread tid[,tid...]> [output-dir] }"
output_dir="${2:-results/profiles}"
perf_bin="${PERF_BIN:-perf}"
seconds="${PERF_SECONDS:-30}"
frequency="${PERF_FREQUENCY:-99}"
# cpu-clock works in VMs without a hardware PMU. DWARF unwinding also works
# with the Release build's omitted frame pointers; neither changes the server.
event="${PERF_EVENT:-cpu-clock}"
call_graph="${PERF_CALL_GRAPH:-dwarf,8192}"
# Thread-only sampling can exclude idle SPDK reactors when investigating the
# blocking TCP workers. IDs must be from the same PID namespace as perf.
case "${PERF_TARGET_KIND:-process}" in
    process) target_flag=-p ;;
    thread) target_flag=-t ;;
    *) echo "PERF_TARGET_KIND must be process or thread" >&2; exit 1 ;;
esac
case "$seconds:$frequency" in *[!0-9:]*|:*|*:) echo "invalid perf duration/frequency" >&2; exit 1;; esac
if [ "$seconds" -lt 1 ] || [ "$seconds" -gt 300 ] ||
   [ "$frequency" -lt 1 ] || [ "$frequency" -gt 1000 ]; then
    echo "perf duration must be 1..300s and frequency 1..1000Hz" >&2
    exit 1
fi
mkdir -p "$output_dir"

"$perf_bin" record -e "$event" -F "$frequency" --call-graph "$call_graph" \
    "$target_flag" "$pid" -o "${output_dir}/chunkserver.perf.data" -- sleep "$seconds"
set --
if [ -n "${PERF_COMMS:-}" ]; then
    set -- --comms "$PERF_COMMS"
fi
"$perf_bin" report --stdio --no-children --call-graph none --sort dso,symbol --percent-limit 0.5 --percentage relative \
    "$@" -i "${output_dir}/chunkserver.perf.data" > "${output_dir}/chunkserver.perf.top.txt"
if ! grep -Eq '^[[:space:]]*[0-9]+\.[0-9]+%' "${output_dir}/chunkserver.perf.top.txt"; then
    echo "perf captured no usable samples for the selected targets/comms" >&2
    exit 1
fi
"$perf_bin" script "$@" -i "${output_dir}/chunkserver.perf.data" > "${output_dir}/chunkserver.perf.script"
