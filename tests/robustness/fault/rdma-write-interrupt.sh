[[ "$pool_mode" == immutable ]]
export OMNISTORE_IMMUTABLE_TEST_MONITOR=127.0.0.1:3333
export OMNISTORE_IMMUTABLE_TEST_POOL="$(cat /lab/pool-id)"
export OMNISTORE_IMMUTABLE_TEST_TRANSPORT=rdma
export OMNISTORE_RDMA_WRITE_TEST_BARRIERS=/lab/write-barriers
mkdir "$OMNISTORE_RDMA_WRITE_TEST_BARRIERS"
log=/lab/rdma-write-interrupt.log
peer_pid=${osd_pids[0]}
/lab/bin/replica-contents-test -test.v -test.run '^TestLiveRDMAWriteInterruptedByOSDExit$' -test.timeout 90s >"$log" 2>&1 &
sdk_pid=$!
finish_write_interrupt() {
    local status=$?
    kill -TERM "$sdk_pid" 2>/dev/null || true
    if [[ "${osd_pids[0]:-}" == "$peer_pid" ]]; then
        kill -CONT "$peer_pid" 2>/dev/null || true
    fi
    cat "$log"
    cleanup "$status"
}
trap finish_write_interrupt EXIT
wait_barrier() {
    local marker=$1
    for ((attempt=0; attempt<600; attempt++)); do
        [[ ! -f "$OMNISTORE_RDMA_WRITE_TEST_BARRIERS/$marker" ]] || return 0
        kill -0 "$sdk_pid" 2>/dev/null || break
        sleep 0.1
    done
    echo "RDMA write interrupt: missing barrier $marker" >&2
    return 1
}
pause_peer_during_write() {
    wait_barrier client-ready
    kill -STOP "$peer_pid"
    timeout 3 bash -c 'until awk '\''$1 == "State:" && $2 == "T" { stopped=1 } END { exit !stopped }'\'' "/proc/$1/status"; do sleep 0.05; done' verify-peer "$peer_pid"
    touch "$OMNISTORE_RDMA_WRITE_TEST_BARRIERS/peer-paused"
    wait_barrier survivors-persisted
}
pause_peer_during_write
kill -KILL "$peer_pid"
wait_status=0
wait "$peer_pid" || wait_status=$?
[[ "$wait_status" == 137 ]]
unset 'osd_pids[0]'
touch "$OMNISTORE_RDMA_WRITE_TEST_BARRIERS/peer-killed"
wait_barrier failure-observed
start_osd 0 write-interrupt-restart
touch "$OMNISTORE_RDMA_WRITE_TEST_BARRIERS/peer-restarted"
wait "$sdk_pid"
grep -E '^--- PASS: TestLiveRDMAWriteInterruptedByOSDExit \(' "$log"
cat "$log"

export OMNISTORE_RDMA_WRITE_TEST_BARRIERS=/lab/client-exit-barriers
mkdir "$OMNISTORE_RDMA_WRITE_TEST_BARRIERS"
log=/lab/rdma-write-client-exit.log
peer_pid=${osd_pids[0]}
OMNISTORE_RDMA_WRITE_TEST_PHASE=client-exit \
    /lab/bin/replica-contents-test -test.v -test.run '^TestLiveRDMAWriteInterruptedByOSDExit$' \
    -test.timeout 90s >"$log" 2>&1 &
sdk_pid=$!
pause_peer_during_write
test -s "$OMNISTORE_RDMA_WRITE_TEST_BARRIERS/abandoned-intent.json"
kill -KILL "$sdk_pid"
wait_status=0
wait "$sdk_pid" || wait_status=$?
[[ "$wait_status" == 137 ]]
kill -CONT "$peer_pid"
verify_log=/lab/rdma-write-client-exit-verify.log
OMNISTORE_RDMA_WRITE_TEST_PHASE=verify-client-exit \
    /lab/bin/replica-contents-test -test.v -test.run '^TestLiveRDMAWriteInterruptedByOSDExit$' \
    -test.timeout 90s | tee "$verify_log"
grep -E '^--- PASS: TestLiveRDMAWriteInterruptedByOSDExit \(' "$verify_log"
echo RDMA_WRITE_CLIENT_EXIT_PASS

ack_log=/lab/rdma-write-ack-loss.log
OMNISTORE_REQUIRED_TEST_DROP_WRITE_ACK=1 \
    /lab/bin/replica-contents-test -test.v -test.run '^TestLiveRequiredReplicaLostRDMAWriteACK$' \
    -test.timeout 90s | tee "$ack_log"
grep -E '^--- PASS: TestLiveRequiredReplicaLostRDMAWriteACK \(' "$ack_log"
echo RDMA_WRITE_INTERRUPT_PASS
