export OMNISTORE_E2E_MONITORS=127.0.0.1:3333 OMNISTORE_E2E_DATA_TRANSPORT=rdma
export OMNISTORE_GO_SDK_E2E=1 OMNISTORE_E2E_POOL_ID="$(cat /lab/pool-id)"
export OMNISTORE_NODE_TEST_POOL="$OMNISTORE_E2E_POOL_ID" OMNISTORE_NATIVE_E2E_POOL_ID="$OMNISTORE_E2E_POOL_ID"
export OMNISTORE_NATIVE_E2E_REFERENCES=/lab/native-refs.json OMNISTORE_E2E_REQUIRE_SPLIT=1
export OMNISTORE_MULTI_PG_MANIFEST=/lab/multi-pg.json

verify_shards() {
    verify_integration_topology "$OMNISTORE_E2E_POOL_ID" "$pool_mode" 2 /lab/pg.json /lab/osds.log | tee "/lab/integration-topology-$1.json"
}

run_sdk() {
    local binary=$1 test_name=$2 phase=$3
    "/lab/bin/$binary" -test.v -test.run "^$test_name$" -test.timeout 150s | tee "/lab/$test_name-$phase.log"
    grep -qE "^--- PASS: ${test_name} \(" "/lab/$test_name-$phase.log"
}

scrape_raft_metrics() {
    curl -fsS --max-time 3 "http://127.0.0.1:$((19109+$1))/metrics"
}

verify_shards baseline
OMNISTORE_MULTI_PG_PHASE=baseline OMNISTORE_MULTI_PG_TOPOLOGY=/lab/integration-topology-baseline.json \
    run_sdk replica-contents-test TestLiveMultiPG baseline
cp /lab/osds.log /lab/osds-before-reopen.json
run_sdk native-sdk-test "$OMNISTORE_NVME_TEST_NAME" baseline
if [[ $pool_mode == immutable ]]; then
    run_sdk replica-contents-test TestLiveImmutableReplicaContents baseline
else
    verify_mutable_apply /lab/integration-topology-baseline.json /lab/mutable-apply-baseline scrape_raft_metrics
    OMNISTORE_NODE_TEST_PHASE=write run_sdk native-sdk-test TestNodeLauncherPersistence baseline
fi

kill -TERM "${osd_pids[@]}"
for node in 0 1 2; do
    wait "${osd_pids[$node]}"
    unset 'osd_pids[node]'
done
for node in 0 1 2; do start_osd "$node" reopen; done
wait_for_pool
verify_shards reopen
OMNISTORE_MULTI_PG_PHASE=reopen OMNISTORE_MULTI_PG_TOPOLOGY=/lab/integration-topology-reopen.json \
    run_sdk replica-contents-test TestLiveMultiPG reopen
jq -es 'map(.osds | sort_by(.osdid) | map([.osdid, .sharded_ports])) | .[0] == .[1]' \
    /lab/osds-before-reopen.json /lab/osds.log >/dev/null
if [[ $pool_mode == immutable ]]; then
    run_sdk replica-contents-test TestLiveImmutableReplicaContents reopen
    OMNISTORE_NATIVE_E2E_RESTART=1 run_sdk native-sdk-test "$OMNISTORE_NVME_TEST_NAME" reopen
else
    OMNISTORE_NODE_TEST_PHASE=read run_sdk native-sdk-test TestNodeLauncherPersistence reopen
    isolation_pool=$(create_integration_isolation_pool /lab/isolation-pg-map.json "${ctl[@]}")
    OMNISTORE_TEST_ISOLATION_POOL_ID="$isolation_pool" run_sdk replica-contents-test TestLiveMixedPoolIsolation reopen
fi
echo RDMA_NVME_CLEAN_REOPEN_PASS
