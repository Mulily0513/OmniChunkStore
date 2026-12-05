#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.

metrics_container_ids=()

check_command() {
    command -v "$1" >/dev/null 2>&1 || {
        echo "[test] required command not found: $1" >&2
        exit 1
    }
}

check_disk_space() {
    local available_kb
    local minimum_kb="${OMNISTORE_TEST_MIN_FREE_KB:-8388608}"

    available_kb="$(df -Pk "$repo_root" | awk 'NR == 2 {print $4}')"
    if [[ -z "$available_kb" || ! "$available_kb" =~ ^[0-9]+$ ]]; then
        echo "[test] unable to determine available disk space" >&2
        return 1
    fi
    if (( available_kb < minimum_kb )); then
        echo "[test] aborting: only $((available_kb / 1024 / 1024)) GiB free; minimum is $((minimum_kb / 1024 / 1024)) GiB" >&2
        return 1
    fi
    echo "[test] disk guard: $((available_kb / 1024 / 1024)) GiB free"
}

check_background_omnistore() {
    # A performance result is not meaningful while another OSD process is
    # competing for the same Docker Desktop VM.  In particular, SPDK reactors
    # are pinned to one core, so an unrelated cluster can turn a normal I/O
    # completion into a false multi-second storage regression.
    if [[ "${OMNISTORE_TEST_ALLOW_BACKGROUND_CLUSTER:-0}" == "1" ]]; then
        echo "[test] background OmniStore check bypassed by OMNISTORE_TEST_ALLOW_BACKGROUND_CLUSTER=1"
        return 0
    fi

    if [[ "${suite:-}" != "performance" && "${suite:-}" != "performance-rados" ]]; then
        return 0
    fi

    local background_osds
    # `docker ps` also lists paused containers. Pausing the developer/test
    # clusters is the supported way to reserve Docker Desktop resources for a
    # benchmark, so only running OSDs should block an isolated run.
    background_osds="$(docker ps --filter status=running --format '{{.Names}}' | rg 'omnistore.*osd' || true)"
    if [[ -n "$background_osds" ]]; then
        echo "[test] aborting performance run: existing OmniStore OSD containers would contaminate the benchmark:" >&2
        printf '%s\n' "$background_osds" >&2
        echo "[test] stop or pause those clusters first, or explicitly set OMNISTORE_TEST_ALLOW_BACKGROUND_CLUSTER=1" >&2
        return 1
    fi
}

run_logged() {
    local name="$1"
    local command_rc
    shift
    check_disk_space
    echo
    echo "[test] >>> $name"
    set +e
    "$@" 2>&1 | tee "$result_dir/$name.log"
    command_rc="${PIPESTATUS[0]}"
    set -e
    if (( command_rc != 0 )); then
        return "$command_rc"
    fi
    check_disk_space
    echo "[test] <<< $name passed"
}

cleanup_temporary_project() {
    # Compose shutdown can block while an SPDK reactor is unwinding.  Kill
    # only this run's containers first, then remove the exact resources that
    # carry this Compose project label.  Never use a global prune here: the
    # developer clusters and their shared caches must remain untouched.
    set +e
    "${compose_with_profile[@]}" kill >/dev/null 2>&1
    "${compose_with_profile[@]}" down -v --remove-orphans --timeout 5 >/dev/null 2>&1

    local container_ids
    container_ids="$(docker ps -aq --filter "label=com.docker.compose.project=$project_name")"
    if [[ -n "$container_ids" ]]; then
        docker rm -f $container_ids >/dev/null 2>&1
    fi

    local volume_ids
    volume_ids="$(docker volume ls -q --filter "label=com.docker.compose.project=$project_name")"
    if [[ -n "$volume_ids" ]]; then
        docker volume rm $volume_ids >/dev/null 2>&1
    fi

    local network_ids
    network_ids="$(docker network ls -q --filter "label=com.docker.compose.project=$project_name")"
    if [[ -n "$network_ids" ]]; then
        docker network rm $network_ids >/dev/null 2>&1
    fi

    # Build and Go dependency caches are shared inputs, not test data. They
    # are deliberately retained so the next suite uses the same binaries and
    # does not create another copy of the toolchain. Remove them explicitly
    # only when a caller opts in.
    if [[ "${OMNISTORE_TEST_CLEAN_CACHE:-0}" == "1" ]]; then
        local cache_volume
        for cache_volume in "${cache_volumes[@]}"; do
            docker volume rm "$cache_volume" >/dev/null 2>&1 || true
        done
    fi
    set -e
}

collect_cluster_diagnostics() {
    local rc="${1:-$?}"
    trap - EXIT
    local log_tail="${OMNISTORE_TEST_LOG_TAIL:-2000}"

    # Keep a bounded copy even for successful runs.  Performance results are
    # not actionable if the temporary cluster is removed before its slow-I/O
    # and retry evidence has been captured.
    set +e
    collect_runtime_metrics
    summarize_runtime_metrics
    "${compose_with_profile[@]}" logs --no-color --tail="$log_tail" >"$result_dir/compose.log" 2>&1
  grep -E 'slow osd request|slow object_store|object_store stages|slow monitor rpc|Monitor gRPC request failed|tcp-rpc|RPC request failed' \
        "$result_dir/compose.log" >"$result_dir/slow-io.log" 2>/dev/null || true
    set -e

    if [[ "$rc" -ne 0 ]]; then
        echo "[test] failed; collecting diagnostics before cleanup"
        "${compose_with_profile[@]}" ps >"$result_dir/compose-ps.txt" 2>&1
        # Capture native thread wait sites before destroying a hung OSD. This
        # requires no debugger, profiler installation, core dump or extra volume.
        local osd
        for osd in omnistore-osd-1 omnistore-osd-2 omnistore-osd-3; do
            "${compose_with_profile[@]}" exec -T "$osd" sh -c '
                for task in /proc/[0-9]*/task/[0-9]*; do
                    [ -r "$task/comm" ] || continue
                    printf "%s " "$task"
                    cat "$task/comm" "$task/wchan" 2>/dev/null
                    printf "\n"
                done
            ' >"$result_dir/$osd.threads.txt" 2>&1 || true
        done
        echo "[test] diagnostics: $result_dir"
    else
        echo "[test] all suites passed"
        echo "[test] results: $result_dir"
    fi

    echo "[test] removing temporary Compose project: $project_name"
    cleanup_temporary_project
    exit "$rc"
}

collect_runtime_metrics() {
    collect_runtime_metrics_snapshot "$result_dir" final

    local service
    while IFS= read -r service; do
        cp "$result_dir/metrics-series/final/${service}.prom" \
            "$result_dir/${service}.metrics" 2>/dev/null || true
        cp "$result_dir/metrics-series/final/${service}.error" \
            "$result_dir/${service}.metrics.error" 2>/dev/null || true
    done < <(metrics_services)
}

# Optional performance diagnostics. Use SPDK's own read-only management RPC,
# not another collector in the data path. Snapshot before/after client execution;
# deltas also include formatting, mount probes and cleanup, not just bench ops.
collect_spdk_iostat_snapshot() {
    local destination="$1"
    local service container_id index
    local rpc=/workspace/OmniChunkStore/build/deps_build/spdk-prefix/src/spdk/scripts/rpc.py
    mkdir -p "$destination"
    for index in 1 2 3; do
        service="omnistore-osd-$index"
        container_id="$("${compose[@]}" ps -q "$service")"
        if [[ -z "$container_id" ]]; then
            echo "[performance] SPDK snapshot missing service: $service" >&2
            return 1
        fi
        if ! docker exec "$container_id" python3 "$rpc" \
            -s "/var/lib/omnistore/osd-$index/osd.sock" -t 10 bdev_get_iostat \
            >"$destination/$service.json" 2>"$destination/$service.error"; then
            echo "[performance] SPDK native iostat failed: $destination/$service.error" >&2
            return 1
        fi
        # Capture actual native limits as well; source defaults may differ from
        # the options in the linked SPDK runtime. Do not infer split size from
        # aggregate byte/operation counters, which include metadata traffic.
        local method
        for method in bdev_get_bdevs framework_get_config; do
            local method_args=("$method")
            if [[ "$method" == framework_get_config ]]; then method_args+=(iobuf); fi
            if ! docker exec "$container_id" python3 "$rpc" \
                -s "/var/lib/omnistore/osd-$index/osd.sock" -t 10 "${method_args[@]}" \
                >"$destination/$service.$method.json" 2>"$destination/$service.$method.error"; then
                echo "[performance] SPDK $method failed: $destination/$service.$method.error" >&2
                return 1
            fi
        done
        # Cache experiments must report actual OCF hit/miss/error counters,
        # not infer a hit from throughput. The RPC is native SPDK and read-only.
        local cache_name
        while IFS= read -r cache_name; do
            [[ -n "$cache_name" ]] || continue
            if ! docker exec "$container_id" python3 "$rpc" \
                -s "/var/lib/omnistore/osd-$index/osd.sock" -t 10 \
                bdev_ocf_get_stats "$cache_name" \
                >"$destination/$service.ocf.json" 2>"$destination/$service.ocf.error"; then
                echo "[performance] SPDK OCF stats failed: $destination/$service.ocf.error" >&2
                return 1
            fi
        done < <(jq -r '.[] | select(.driver_specific.mode == "wt") | .name' \
            "$destination/$service.bdev_get_bdevs.json")
    done
}

summarize_runtime_metrics() {
    local summary="$result_dir/performance-summary.txt"
    local series_dir="$result_dir/metrics-series"
    local service final leaders value metric

    {
        echo "run=$run_id"
        echo "suite=$suite"
        echo
        echo "[leader-distribution]"
        local leader_values=""
        for service in omnistore-osd-1 omnistore-osd-2 omnistore-osd-3; do
            final="$series_dir/final/${service}.prom"
            [[ -f "$final" ]] || continue
            leaders="$(awk '/^omnistore_chunkserver_raft_groups\{state="leader"\}/ {print $NF; exit}' "$final")"
            leaders="${leaders:-0}"
            echo "$service leaders=$leaders"
            leader_values+="$leaders\n"
        done
        if [[ -n "$leader_values" ]]; then
            read -r leader_min leader_max leader_total < <(
                printf '%b' "$leader_values" | awk '
                    NF { if (count == 0 || $1 < min) min = $1; if (count == 0 || $1 > max) max = $1; total += $1; count++ }
                    END { if (count > 0) printf "%d %d %d\n", min, max, total }
                '
            )
            echo "leader_total=${leader_total:-0} leader_min=${leader_min:-0} leader_max=${leader_max:-0} leader_spread=$(( ${leader_max:-0} - ${leader_min:-0} ))"
            if (( ${leader_max:-0} - ${leader_min:-0} > 1 )); then
                echo "warning=leader_distribution_skewed; compare throughput only with another run having a similar distribution"
            fi
        fi

        echo
        echo "[stage-average-seconds]"
        for service in omnistore-osd-1 omnistore-osd-2 omnistore-osd-3; do
            final="$series_dir/final/${service}.prom"
            [[ -f "$final" ]] || continue
            echo "$service"
            awk '
                function label(s, name, p, rest, q) {
                    p = index(s, name "=\"")
                    if (!p) return ""
                    rest = substr(s, p + length(name) + 2)
                    q = index(rest, "\"")
                    return substr(rest, 1, q - 1)
                }
                $1 ~ /^omnistore_chunkserver_stage_duration_seconds_count/ {
                    key = label($1, "operation") ":" label($1, "stage")
                    count[key] += $NF
                }
                $1 ~ /^omnistore_chunkserver_stage_duration_seconds_sum/ {
                    key = label($1, "operation") ":" label($1, "stage")
                    sum[key] += $NF
                }
                END {
                    for (key in count) {
                        if (count[key] > 0)
                            printf "%s count=%s sum=%s avg=%s\n", key, count[key], sum[key], sum[key] / count[key]
                    }
                }
            ' "$final" | sort
        done

        echo
        echo "[object-stage-average-seconds]"
        echo "# Size/result-separated completion waits; overlap with stage metrics, do not sum."
        for service in omnistore-osd-1 omnistore-osd-2 omnistore-osd-3; do
            final="$series_dir/final/${service}.prom"
            [[ -f "$final" ]] || continue
            echo "$service"
            awk '
                function label(s, name, p, rest, q) {
                    p = index(s, name "=\"")
                    if (!p) return ""
                    rest = substr(s, p + length(name) + 2)
                    q = index(rest, "\"")
                    return substr(rest, 1, q - 1)
                }
                $1 ~ /^omnistore_chunkserver_object_stage_duration_seconds_(count|sum)/ {
                    key = label($1, "operation") ":" label($1, "stage") ":" \
                          label($1, "size_class") ":" label($1, "result")
                    if ($1 ~ /_count/) count[key] += $NF
                    if ($1 ~ /_sum/) sum[key] += $NF
                }
                END {
                    for (key in count) {
                        if (count[key] > 0)
                            printf "%s count=%s sum=%s avg=%s\n", key, count[key], sum[key], sum[key] / count[key]
                    }
                }
            ' "$final" | sort
        done

        echo
        echo "[monitor-stage-average-seconds]"
        for service in omnistore-monitor-1 omnistore-monitor-2 omnistore-monitor-3; do
            final="$series_dir/final/${service}.prom"
            [[ -f "$final" ]] || continue
            echo "$service"
            awk '
                function label(s, name, p, rest, q) {
                    p = index(s, name "=\"")
                    if (!p) return ""
                    rest = substr(s, p + length(name) + 2)
                    q = index(rest, "\"")
                    return substr(rest, 1, q - 1)
                }
                $1 ~ /^omnistore_monitor_stage_duration_seconds_count/ {
                    key = label($1, "operation") ":" label($1, "stage")
                    count[key] += $NF
                }
                $1 ~ /^omnistore_monitor_stage_duration_seconds_sum/ {
                    key = label($1, "operation") ":" label($1, "stage")
                    sum[key] += $NF
                }
                END {
                    for (key in count) {
                        if (count[key] > 0)
                            printf "%s count=%s sum=%s avg=%s\n", key, count[key], sum[key], sum[key] / count[key]
                    }
                }
            ' "$final" | sort
        done

        echo
        echo "[raft-log-io-breakdown]"
        for service in omnistore-osd-1 omnistore-osd-2 omnistore-osd-3; do
            final="$series_dir/final/${service}.prom"
            [[ -f "$final" ]] || continue
            awk '
                function label(s, name, p, rest, q) {
                    p = index(s, name "=\"")
                    if (!p) return ""
                    rest = substr(s, p + length(name) + 2)
                    q = index(rest, "\"")
                    return substr(rest, 1, q - 1)
                }
                $1 ~ /^omnistore_chunkserver_stage_duration_seconds_(count|sum)/ {
                    stage = label($1, "stage")
                    if (stage == "log_blob_submit" || stage == "log_blob_io") {
                        if ($1 ~ /_count/) count[stage] += $NF
                        if ($1 ~ /_sum/) sum[stage] += $NF
                    }
                }
                END {
                    submit_avg = count["log_blob_submit"] > 0 ? sum["log_blob_submit"] / count["log_blob_submit"] : 0
                    io_avg = count["log_blob_io"] > 0 ? sum["log_blob_io"] / count["log_blob_io"] : 0
                    ratio = submit_avg > 0 ? io_avg / submit_avg : 0
                    printf "log_blob_submit_avg=%g log_blob_io_avg=%g completion_to_submit_ratio=%g\n",
                        submit_avg, io_avg, ratio
                }
            ' "$final" | sed "s/^/$service /"
        done

        echo
        echo "[object-io-breakdown]"
        for service in omnistore-osd-1 omnistore-osd-2 omnistore-osd-3; do
            final="$series_dir/final/${service}.prom"
            [[ -f "$final" ]] || continue
            awk '
                function label(s, name, p, rest, q) {
                    p = index(s, name "=\"")
                    if (!p) return ""
                    rest = substr(s, p + length(name) + 2)
                    q = index(rest, "\"")
                    return substr(rest, 1, q - 1)
                }
                $1 ~ /^omnistore_chunkserver_stage_duration_seconds_(count|sum)/ {
                    operation = label($1, "operation")
                    stage = label($1, "stage")
                    if ((operation == "read" || operation == "write") &&
                        (stage == "backend_submit" || stage == "backend_io")) {
                        seen[operation] = 1
                        if ($1 ~ /_count/) count[operation, stage] += $NF
                        if ($1 ~ /_sum/) sum[operation, stage] += $NF
                    }
                }
                END {
                    for (op in seen) {
                        submit_count = count[op, "backend_submit"]
                        io_count = count[op, "backend_io"]
                        submit_avg = submit_count > 0 ? sum[op, "backend_submit"] / submit_count : 0
                        io_avg = io_count > 0 ? sum[op, "backend_io"] / io_count : 0
                        ratio = submit_avg > 0 ? io_avg / submit_avg : 0
                        printf "%s backend_submit_avg=%g backend_io_avg=%g completion_to_submit_ratio=%g\n",
                            op, submit_avg, io_avg, ratio
                    }
                }
            ' "$final" | sed "s/^/$service /"
        done

        echo
        echo "[stage-quantiles-seconds]"
        for service in omnistore-osd-1 omnistore-osd-2 omnistore-osd-3; do
            final="$series_dir/final/${service}.prom"
            [[ -f "$final" ]] || continue
            echo "$service"
            awk '
                function label(s, name, p, rest, q) {
                    p = index(s, name "=\"")
                    if (!p) return ""
                    rest = substr(s, p + length(name) + 2)
                    q = index(rest, "\"")
                    return substr(rest, 1, q - 1)
                }
                $1 ~ /^omnistore_chunkserver_stage_duration_seconds_count/ {
                    key = label($1, "operation") ":" label($1, "stage")
                    count[key] += $NF
                }
                $1 ~ /^omnistore_chunkserver_stage_duration_seconds_bucket/ {
                    key = label($1, "operation") ":" label($1, "stage")
                    le = label($1, "le")
                    if (le != "+Inf") {
                        bucket_count[key]++
                        bucket_bound[key, bucket_count[key]] = le + 0
                        bucket_value[key, bucket_count[key]] += $NF
                    }
                }
                function quantile(key, fraction,    target, i) {
                    target = count[key] * fraction
                    for (i = 1; i <= bucket_count[key]; i++) {
                        if (bucket_value[key, i] >= target)
                            return bucket_bound[key, i]
                    }
                    return "+Inf"
                }
                END {
                    for (key in count) {
                        if (count[key] > 0)
                            printf "%s count=%s p50_le=%s p95_le=%s p99_le=%s\n",
                              key, count[key], quantile(key, 0.50),
                              quantile(key, 0.95), quantile(key, 0.99)
                    }
                }
            ' "$final" | sort
        done

        echo
        echo "[batch-average-entries]"
        awk '/^omnistore_chunkserver_raft_flush_batch_entries_count\{/ {count += $NF}
             /^omnistore_chunkserver_raft_flush_batch_entries_sum\{/ {sum += $NF}
             END {if (count > 0) printf "count=%d sum=%g avg=%g\n", count, sum, sum / count; else print "count=0 sum=0 avg=0"}' \
            "$series_dir"/final/omnistore-osd-*.prom 2>/dev/null || true

        echo
        echo "[raft-log-batch]"
        for service in omnistore-osd-1 omnistore-osd-2 omnistore-osd-3; do
            final="$series_dir/final/${service}.prom"
            [[ -f "$final" ]] || continue
            awk '
                /^omnistore_chunkserver_raft_log_bytes_total / {
                    bytes = $NF
                }
                /^omnistore_chunkserver_raft_log_batch_bytes_count / {
                    count = $NF
                }
                /^omnistore_chunkserver_raft_log_batch_bytes_sum / {
                    sum = $NF
                }
                /^omnistore_chunkserver_raft_log_batch_bytes_bucket\{le="(262144|1048576|4194304)"\}/ {
                    if ($1 ~ /le="262144"/) le_256k = $NF
                    if ($1 ~ /le="1048576"/) le_1m = $NF
                    if ($1 ~ /le="4194304"/) le_4m = $NF
                }
                END {
                    avg = count > 0 ? sum / count : 0
                    printf "bytes_total=%g batch_count=%g avg_batch_bytes=%g le_256k=%g le_1m=%g le_4m=%g\n",
                        bytes + 0, count + 0, avg, le_256k + 0, le_1m + 0, le_4m + 0
                }
            ' "$final" | sed "s/^/$service /"
        done

        echo
        echo "[sample-stats]"
        for service in omnistore-osd-1 omnistore-osd-2 omnistore-osd-3; do
            echo "$service"
            for metric in \
                omnistore_chunkserver_spdk_reactor_busy_ratio \
                omnistore_chunkserver_spdk_bdev_queue_depth \
                omnistore_chunkserver_raft_queue_depth \
                omnistore_chunkserver_raft_pg_queue_depth \
                omnistore_chunkserver_raft_commit_lag \
                omnistore_chunkserver_raft_apply_lag; do
                stats="$(rg "^${metric}( |\\{|$)" "$series_dir"/sample-*/"${service}.prom" 2>/dev/null |
                    awk '{v=$NF + 0; n++; sum += v; if (n == 1 || v < min) min = v; if (v > max) max = v}
                         END {if (n == 0) print "count=0 avg=0 min=0 max=0"; else printf "count=%d avg=%g min=%g max=%g", n, sum / n, min, max}')"
                echo "$metric $stats"
            done
        done

        echo
        echo "[slow-io-events]"
        if [[ -f "$result_dir/slow-io.log" ]]; then
            printf "slow_osd_requests=%s\n" "$(rg -c 'slow osd request' "$result_dir/slow-io.log" || true)"
            printf "slow_object_store=%s\n" "$(rg -c 'slow object_store' "$result_dir/slow-io.log" || true)"
            printf "slow_monitor_rpc=%s\n" "$(rg -c 'slow monitor rpc' "$result_dir/slow-io.log" || true)"
        else
            echo "slow_osd_requests=0"
            echo "slow_object_store=0"
            echo "slow_monitor_rpc=0"
        fi
    } >"$summary"
    echo "[test] performance summary: $summary"
}

metrics_services() {
    printf '%s\n' \
        omnistore-monitor-1 \
        omnistore-monitor-2 \
        omnistore-monitor-3 \
        omnistore-osd-1 \
        omnistore-osd-2 \
        omnistore-osd-3
}

resolve_runtime_metrics_containers() {
    local service container_id index
    metrics_container_ids=()
    while IFS= read -r service; do
        case "$service" in
            omnistore-monitor-1) index=0 ;;
            omnistore-monitor-2) index=1 ;;
            omnistore-monitor-3) index=2 ;;
            omnistore-osd-1) index=3 ;;
            omnistore-osd-2) index=4 ;;
            omnistore-osd-3) index=5 ;;
            *) continue ;;
        esac
        container_id="$("${compose_with_profile[@]}" ps -q "$service" 2>/dev/null | head -n 1)"
        if [[ -n "$container_id" ]]; then
            metrics_container_ids[$index]="$container_id"
        fi
    done < <(metrics_services)
}

metrics_container_id_for() {
    local service="$1"
    local index
    case "$service" in
        omnistore-monitor-1) index=0 ;;
        omnistore-monitor-2) index=1 ;;
        omnistore-monitor-3) index=2 ;;
        omnistore-osd-1) index=3 ;;
        omnistore-osd-2) index=4 ;;
        omnistore-osd-3) index=5 ;;
        *) return 0 ;;
    esac
    printf '%s' "${metrics_container_ids[$index]:-}"
}

collect_runtime_metrics_snapshot() {
    local output_dir="$1"
    local sample_name="$2"
    local service endpoint output_file error_file container_id
    local sample_dir="$output_dir/metrics-series/$sample_name"
    local timestamp
    local -a scrape_pids=()

    timestamp="$(date +%s.%N)"
    mkdir -p "$sample_dir"
    printf 'sample=%s\ntimestamp_unix=%s\n' "$sample_name" "$timestamp" \
        >"$sample_dir/metadata"

    while IFS= read -r service; do
        if [[ "$service" == omnistore-monitor-* ]]; then
            endpoint="http://127.0.0.1:3332/metrics"
        else
            endpoint="http://127.0.0.1:9100/metrics"
        fi
        output_file="$sample_dir/${service}.prom"
        error_file="$sample_dir/${service}.error"
        # The build image contains curl. A failed scrape is recorded as a
        # bounded diagnostic and must never hide the benchmark result.
        container_id="$(metrics_container_id_for "$service")"
        if [[ -n "$container_id" ]]; then
            docker exec "$container_id" \
                curl --fail --silent --show-error --max-time 5 "$endpoint" \
                < /dev/null >"$output_file" 2>"$error_file" &
        else
            "${compose_with_profile[@]}" exec -T "$service" \
                curl --fail --silent --show-error --max-time 5 "$endpoint" \
                < /dev/null >"$output_file" 2>"$error_file" &
        fi
        scrape_pids+=("$!")
    done < <(metrics_services)

    # A sequential scrape took several seconds on Docker Desktop and made a
    # nominal one-second interval misleading. Wait for this batch only after
    # all targets have been started so a sample represents one time point.
    local scrape_pid
    for scrape_pid in "${scrape_pids[@]}"; do
        wait "$scrape_pid" >/dev/null 2>&1 || true
    done
}

start_runtime_metrics_sampler() {
    if [[ "${OMNISTORE_TEST_METRICS_SAMPLING:-0}" != "1" ]]; then
        return 0
    fi

    local interval="${OMNISTORE_TEST_METRICS_INTERVAL_SEC:-1}"
    if [[ ! "$interval" =~ ^(0\.[0-9]+|[1-9][0-9]*(\.[0-9]+)?)$ ]]; then
        echo "[test] OMNISTORE_TEST_METRICS_INTERVAL_SEC must be positive" >&2
        return 1
    fi

    local sampler_dir="$result_dir/metrics-series"
    mkdir -p "$sampler_dir"
    resolve_runtime_metrics_containers
    echo "[test] starting runtime metrics sampler: interval=${interval}s"
    (
        local sample=0
        while :; do
            collect_runtime_metrics_snapshot "$result_dir" "sample-$(printf '%06d' "$sample")"
            sample=$((sample + 1))
            sleep "$interval"
        done
    ) >"$sampler_dir/sampler.log" 2>&1 &
    metrics_sampler_pid=$!
}

stop_runtime_metrics_sampler() {
    if [[ -z "${metrics_sampler_pid:-}" ]]; then
        return 0
    fi

    kill "$metrics_sampler_pid" >/dev/null 2>&1 || true
    wait "$metrics_sampler_pid" >/dev/null 2>&1 || true
    metrics_sampler_pid=""
    echo "[test] runtime metrics samples: $result_dir/metrics-series"
}
