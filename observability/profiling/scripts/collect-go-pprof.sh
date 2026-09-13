#!/usr/bin/env sh
set -eu

target="${1:?usage: $0 <monitor-host:port> [output-dir]}"
output_dir="${2:-results/profiles}"
mkdir -p "$output_dir"

curl --fail --silent --show-error "http://${target}/debug/pprof/profile?seconds=30" \
  -o "${output_dir}/monitor-cpu.pb.gz"
curl --fail --silent --show-error "http://${target}/debug/pprof/heap" \
  -o "${output_dir}/monitor-heap.pb.gz"
