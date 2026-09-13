#!/usr/bin/env bash
set -euo pipefail

input="${1:?usage: $0 <stack-or-perf-script> [output-svg]}"
output="${2:-${input%.*}.svg}"
flamegraph_dir="${FLAMEGRAPH_DIR:-}"

find_tool() {
  if [ -n "$flamegraph_dir" ] && [ -x "${flamegraph_dir}/$1" ]; then
    printf '%s\n' "${flamegraph_dir}/$1"
    return 0
  fi
  command -v "$1" 2>/dev/null
}

case "$input" in
  *.perf.script)
    collapse="$(find_tool stackcollapse-perf.pl)"
    ;;
  *.ebpf.stacks)
    collapse="$(find_tool stackcollapse-bpftrace.pl || find_tool stackcollapse-bcc.pl)"
    ;;
  *)
    echo "input must end in .perf.script or .ebpf.stacks" >&2
    exit 2
    ;;
esac

flamegraph="$(find_tool flamegraph.pl)"
"$collapse" < "$input" | "$flamegraph" > "$output"
printf 'wrote %s\n' "$output"
