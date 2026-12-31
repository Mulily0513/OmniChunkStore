[[ "$pool_mode" == mutable ]]
OMNISTORE_RDMA_TEST_ENDPOINT=$(jq -er '
    .osds[] | select(.osdid == 1 and .isup and .isin) |
    .sharded_ports["0"].endpoints[] | select(.transport == 2) | "\(.address):\(.port)"
' /lab/osds.log)
export OMNISTORE_RDMA_TEST_ENDPOINT OMNISTORE_RDMA_TEST_PEER_PID="${osd_pids[0]}"
tests=(TestDeadlineAfterNativeHandoffDoesNotRetry TestLiveDeadlineThenResume TestLiveCloseWhilePeerPaused TestLivePreparedPayloadCancellation)
selection=$(IFS='|'; echo "${tests[*]}")
/lab/bin/rdma-lifecycle-test -test.v -test.run "^($selection)$" -test.timeout 90s | tee /lab/rdma-lifecycle.log
for test_name in "${tests[@]}"; do
    grep -E "^--- PASS: ${test_name} \\(" /lab/rdma-lifecycle.log
done

verify_rdma_reconnect() {
    local sdk_pid old_pid=${osd_pids[0]} exit_status=0 before_qp after_qp
    export OMNISTORE_GO_SDK_E2E=1 OMNISTORE_E2E_DATA_TRANSPORT=rdma OMNISTORE_E2E_MONITORS=127.0.0.1:3333
    export OMNISTORE_E2E_POOL_ID="$(cat /lab/pool-id)" OMNISTORE_NODE_TEST_POOL="$(cat /lab/pool-id)"
    export OMNISTORE_RDMA_TEST_BARRIERS
    OMNISTORE_RDMA_TEST_BARRIERS=$(mktemp -d /lab/rdma-reconnect.XXXXXX)
    check_data() {
        local test_name=$1 stage=$2
        /lab/bin/native-sdk-test -test.v -test.run "^$test_name$" -test.timeout 45s | tee "/lab/rdma-reconnect-$stage.log"
        grep -E "^--- PASS: ${test_name} \\(" "/lab/rdma-reconnect-$stage.log"
    }
    wait_barrier() {
        local name=$1 deadline=$((SECONDS + 20))
        until [[ -f "$OMNISTORE_RDMA_TEST_BARRIERS/$name" ]]; do
            if ! kill -0 "$sdk_pid" 2>/dev/null || (( SECONDS >= deadline )); then
                cat /lab/rdma-reconnect.log >&2
                echo "missing RDMA barrier: $name" >&2
                return 1
            fi
            sleep 0.05
        done
    }
    OMNISTORE_NODE_TEST_PHASE=write check_data TestNodeLauncherPersistence baseline
    /lab/bin/rdma-lifecycle-test -test.v -test.run '^TestLiveReconnectSameClient$' -test.timeout 90s > /lab/rdma-reconnect.log 2>&1 &
    sdk_pid=$!
    wait_barrier client-ready
    rdma -j resource show qp link rxe0/1 > /lab/rdma-reconnect-before.json
    thread_ids() {
        local task
        for task in /proc/"$1"/task/[0-9]*; do printf '%s\n' "${task##*/}"; done | jq -s .
    }
    client_qp() {
        local client peer
        client=$(thread_ids "$sdk_pid")
        peer=$(thread_ids "$1")
        jq -er --argjson client "$client" --argjson peer "$peer" '
            def owned_by($threads): .pid as $tid | ($threads | index($tid)) != null;
            . as $qps | [ .[] | select(owned_by($client) and .type == "RC" and .state == "RTS") |
                . as $local | select(any($qps[]; owned_by($peer) and .lqpn == $local.rqpn and .rqpn == $local.lqpn)) | .lqpn ] |
            if length == 1 then .[0] else error("expected exactly one connected client QP") end
        ' "$2"
    }
    before_qp=$(client_qp "$old_pid" /lab/rdma-reconnect-before.json)
    kill -KILL "$old_pid"
    wait "$old_pid" || exit_status=$?
    test "$exit_status" -eq 137
    unset 'osd_pids[0]'
    touch "$OMNISTORE_RDMA_TEST_BARRIERS/peer-stopped"
    wait_barrier failure-observed
    "${ctl[@]}" --timeout 2s osd list --output json > /lab/rdma-reconnect-control-plane.json
    jq -e '.osds | length == 3' /lab/rdma-reconnect-control-plane.json >/dev/null
    start_osd 0 reconnect
    grep -F "Started RDMA RPC server on shard 0, port ${OMNISTORE_RDMA_TEST_ENDPOINT##*:}" /lab/osd-0-reconnect.log
    touch "$OMNISTORE_RDMA_TEST_BARRIERS/peer-restarted"
    wait_barrier client-recovered
    rdma -j resource show qp link rxe0/1 > /lab/rdma-reconnect-after.json
    after_qp=$(client_qp "${osd_pids[0]}" /lab/rdma-reconnect-after.json)
    test "$before_qp" != "$after_qp"
    echo "RDMA QP replaced for client PID $sdk_pid: $before_qp -> $after_qp"
    touch "$OMNISTORE_RDMA_TEST_BARRIERS/recovery-checked"
    wait "$sdk_pid" || { cat /lab/rdma-reconnect.log >&2; return 1; }
    cat /lab/rdma-reconnect.log
    grep -E '^--- PASS: TestLiveReconnectSameClient \(' /lab/rdma-reconnect.log
    wait_for_pool
    OMNISTORE_NODE_TEST_PHASE=read check_data TestNodeLauncherPersistence recovered
    check_data TestDockerClusterGoSDK new-io
}
verify_rdma_reconnect
echo RDMA_LIFECYCLE_PASS
