# Profiling

Profiling is on-demand and out of the request hot path.

- Go Monitor exposes `net/http/pprof` only when enabled in configuration.
- C++ ChunkServer profiling is collected externally with `perf`, eBPF, or the
  profiler supplied by the deployment image. No per-function timers are added
  to the data path.

Keep generated profiles under the test result directory and do not commit
them. See [the collection scripts](../../deploy/observability/profiling/scripts/) for the standard collection entry points.

The recommended workflow is:

1. Use `collect-go-pprof.sh` for Monitor CPU and heap profiles.
2. Use `collect-cpp-perf.sh` for a portable native CPU profile.
3. On a Linux host with BCC or bpftrace, use `collect-cpp-ebpf.sh` when the
   question involves scheduler, off-CPU, or kernel time.
4. Use `render-flamegraph.sh` with the Brendan Gregg FlameGraph scripts to
   convert a collected stack file into an SVG.

The eBPF and FlameGraph scripts are thin command wrappers around those mature
tools; they do not add a profiler or sampling logic to OmniStore itself.
