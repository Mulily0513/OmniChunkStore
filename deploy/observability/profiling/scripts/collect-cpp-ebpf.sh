#!/usr/bin/env bash
set -euo pipefail

pid="${1:?usage: $0 <chunkserver-pid> [output-dir]}"
output_dir="${2:-results/profiles}"
duration="${PERF_SECONDS:-30}"
frequency="${PERF_FREQUENCY:-99}"
mkdir -p "$output_dir"

if command -v profile-bpfcc >/dev/null 2>&1; then
  profile-bpfcc -p "$pid" -F "$frequency" -d "$duration" \
    > "${output_dir}/chunkserver.ebpf.stacks"
  exit 0
fi

if command -v bpftrace >/dev/null 2>&1; then
  bpftrace -e "profile:hz:${frequency} /pid == ${pid}/ { @[ustack] = count(); } interval:s:${duration} { exit(); }" \
    > "${output_dir}/chunkserver.ebpf.stacks"
  exit 0
fi

echo "neither profile-bpfcc nor bpftrace is installed" >&2
exit 127
