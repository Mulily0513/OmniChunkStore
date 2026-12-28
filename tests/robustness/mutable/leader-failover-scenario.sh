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
        local replacement replacement_term follower rejoined="$result_dir/follower-leader.json"
        read -r replacement replacement_term follower < <(jq -er --arg pool "$pool_id" --argjson old "$leader" '
            .pgs[$pool].pi[] | select((.pgid // 0) == 0) |
            .observed_leader_id as $next |
            (.osdid - [$old, $next]) as $followers | select(($followers | length) == 1) |
            [$next, .observed_leader_term, $followers[0]] | @tsv
        ' "$after")
        OMNISTORE_NODE_TEST_PHASE=quorum-write run_case TestNodeLauncherPersistence two-replica-commit
        echo "[robustness] kill replacement OSD $replacement while OSD $leader remains down"
        kill_replicas "$replacement"
        OMNISTORE_NODE_TEST_PHASE=no-majority run_case TestNodeLauncherPersistence no-majority
        echo "[robustness] start stale OSD $leader; OSD $follower must lead PG 0 with the newer log"
        start_replicas "$leader"
        changed=false
        for attempt in {1..30}; do
            if read_pg_map >"$rejoined" && jq -e --arg pool "$pool_id" --argjson follower "$follower" --argjson term "$replacement_term" '
                any(.pgs[$pool].pi[]; (.pgid // 0) == 0 and .observed_leader_id == $follower and .observed_leader_term > $term)
            ' "$rejoined" >/dev/null; then
                changed=true
                break
            fi
            sleep 1
        done
        if [[ "$changed" != true ]]; then
            cat "$after" "$rejoined" >&2
            return 1
        fi
        OMNISTORE_NODE_TEST_PHASE=quorum-read run_case TestNodeLauncherPersistence surviving-follower
        restart_replicas "$replacement"
        OMNISTORE_NODE_TEST_PHASE=quorum-read run_case TestNodeLauncherPersistence recovered
    else
        restart_replicas "$leader"
        OMNISTORE_NODE_TEST_PHASE=read run_case TestNodeLauncherPersistence recovered
    fi
    run_case TestDockerClusterGoSDK post-recovery
    echo MUTABLE_LEADER_FAILOVER_PASS
}
