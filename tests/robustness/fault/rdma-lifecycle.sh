[[ "$pool_mode" == mutable ]]
OMNISTORE_RDMA_TEST_ENDPOINT=$(jq -er '
    .osds[] | select(.osdid == 1 and .isup and .isin) |
    .sharded_ports["0"].endpoints[] | select(.transport == 2) | "\(.address):\(.port)"
' /lab/osds.log)
export OMNISTORE_RDMA_TEST_ENDPOINT OMNISTORE_RDMA_TEST_PEER_PID="${osd_pids[0]}"
tests=(TestLiveDeadlineThenResume TestLiveCloseWhilePeerPaused TestLivePreparedPayloadCancellation)
selection=$(IFS='|'; echo "${tests[*]}")
/lab/bin/rdma-lifecycle-test -test.v -test.run "^($selection)$" -test.timeout 90s | tee /lab/rdma-lifecycle.log
for test_name in "${tests[@]}"; do
    grep -E "^--- PASS: ${test_name} \\(" /lab/rdma-lifecycle.log
done
echo RDMA_LIFECYCLE_PASS
