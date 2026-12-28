export OMNISTORE_E2E_MONITORS=127.0.0.1:3333 OMNISTORE_E2E_DATA_TRANSPORT=rdma
export OMNISTORE_GO_SDK_E2E=1 OMNISTORE_E2E_POOL_ID="$(cat /lab/pool-id)"
export OMNISTORE_NODE_TEST_POOL="$OMNISTORE_E2E_POOL_ID" OMNISTORE_NATIVE_E2E_POOL_ID="$OMNISTORE_E2E_POOL_ID"
export OMNISTORE_NATIVE_E2E_REFERENCES=/lab/native-refs.json OMNISTORE_E2E_REQUIRE_SPLIT=1

verify_shards() {
    jq -e --arg pool "$OMNISTORE_E2E_POOL_ID" '
        [.pgs[$pool].pi[] | (.coreindex // 0)] | sort == [0,1]
    ' /lab/pg.json >/dev/null
    jq -e '.osds | length == 3 and all(.[].sharded_ports;
        keys == ["0","1"] and all(.[]; [.endpoints[].transport] == [2])
    )' /lab/osds.log >/dev/null
}

run_sdk() {
    local binary=$1 test_name=$2 phase=$3
    "/lab/bin/$binary" -test.v -test.run "^$test_name$" -test.timeout 150s | tee "/lab/$test_name-$phase.log"
    grep -qE "^--- PASS: ${test_name} \(" "/lab/$test_name-$phase.log"
}

verify_shards
cp /lab/osds.log /lab/osds-before-reopen.json
run_sdk native-sdk-test "$OMNISTORE_NVME_TEST_NAME" baseline
if [[ $pool_mode == immutable ]]; then
    run_sdk replica-contents-test TestLiveImmutableReplicaContents baseline
else
    OMNISTORE_NODE_TEST_PHASE=write run_sdk native-sdk-test TestNodeLauncherPersistence baseline
fi

kill -TERM "${osd_pids[@]}"
for node in 0 1 2; do
    wait "${osd_pids[$node]}"
    unset 'osd_pids[node]'
done
for node in 0 1 2; do start_osd "$node" reopen; done
wait_for_pool
verify_shards
jq -es 'map(.osds | sort_by(.osdid) | map([.osdid, .sharded_ports])) | .[0] == .[1]' \
    /lab/osds-before-reopen.json /lab/osds.log >/dev/null
if [[ $pool_mode == immutable ]]; then
    run_sdk replica-contents-test TestLiveImmutableReplicaContents reopen
    OMNISTORE_NATIVE_E2E_RESTART=1 run_sdk native-sdk-test "$OMNISTORE_NVME_TEST_NAME" reopen
else
    OMNISTORE_NODE_TEST_PHASE=read run_sdk native-sdk-test TestNodeLauncherPersistence reopen
fi
echo RDMA_NVME_CLEAN_REOPEN_PASS
