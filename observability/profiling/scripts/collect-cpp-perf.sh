#!/usr/bin/env sh
set -eu

pid="${1:?usage: $0 <chunkserver-pid> [output-dir] }"
output_dir="${2:-results/profiles}"
mkdir -p "$output_dir"

perf record -F "${PERF_FREQUENCY:-99}" -g -p "$pid" -o "${output_dir}/chunkserver.perf.data" -- sleep "${PERF_SECONDS:-30}"
perf script -i "${output_dir}/chunkserver.perf.data" > "${output_dir}/chunkserver.perf.script"
