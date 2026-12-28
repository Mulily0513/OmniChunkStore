run_leader_failover_scenario() {
    OMNISTORE_NODE_TEST_PHASE=write run_case TestNodeLauncherPersistence baseline
    local baseline="$result_dir/leader-before.json" after="$result_dir/leader-after.json"
    local leader term attempt changed=false
    read_pg_map >"$baseline"
    read -r leader term < <(jq -er --arg pool "$pool_id" '
        .pgs[$pool].pi[] | select((.pgid // 0) == 0 and .observed_leader_id > 0 and .observed_leader_term > 0) |
        [.observed_leader_id, .observed_leader_term] | @tsv
    ' "$baseline")
    echo "[robustness] kill PG 0 leader OSD $leader (term $term)"
    kill_replicas "$leader"
    for attempt in {1..30}; do
        if read_pg_map >"$after" && jq -e --arg pool "$pool_id" --argjson old "$leader" --argjson term "$term" '
            any(.pgs[$pool].pi[]; (.pgid // 0) == 0 and .observed_leader_id > 0 and
                .observed_leader_id != $old and .observed_leader_term > $term)
        ' "$after" >/dev/null; then
            changed=true
            break
        fi
        sleep 1
    done
    if [[ "$changed" != true ]]; then
        cat "$baseline" "$after" >&2
        return 1
    fi
    OMNISTORE_NODE_TEST_PHASE=read run_case TestNodeLauncherPersistence degraded
    if [[ "${OMNISTORE_TEST_MUTABLE_MAJORITY_LOSS:-0}" == 1 ]]; then
        local replacement
        replacement=$(jq -er --arg pool "$pool_id" '
            .pgs[$pool].pi[] | select((.pgid // 0) == 0) | .observed_leader_id
        ' "$after")
        echo "[robustness] kill replacement OSD $replacement while OSD $leader remains down"
        kill_replicas "$replacement"
        OMNISTORE_NODE_TEST_PHASE=no-majority run_case TestNodeLauncherPersistence no-majority
        restart_replicas "$leader" "$replacement"
    else
        restart_replicas "$leader"
    fi
    OMNISTORE_NODE_TEST_PHASE=read run_case TestNodeLauncherPersistence recovered
    run_case TestDockerClusterGoSDK post-recovery
    echo MUTABLE_LEADER_FAILOVER_PASS
}
