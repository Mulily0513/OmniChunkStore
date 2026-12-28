run_required_replica_scenario() {
    run_case TestNativeWriteOnceCluster
    run_replica_case TestLiveImmutableReplicaContents baseline
    OMNISTORE_TEST_PARTIAL_DELETE_PHASE=prepare run_replica_case TestLiveImmutablePartialDelete prepare
    echo '[robustness] stop required replica OSD 3: no Put may report success'
    kill_replicas 3
    OMNISTORE_IMMUTABLE_UNAVAILABLE_CHECK=1 run_case TestDockerImmutableUnavailable
    OMNISTORE_TEST_PARTIAL_DELETE_PHASE=outage run_replica_case TestLiveImmutablePartialDelete outage

    echo '[robustness] crash remaining OSDs and restart all three with the same volumes'
    kill_replicas 1 2
    restart_replicas
    run_replica_case TestLiveImmutableReplicaContents recovered
    OMNISTORE_TEST_PARTIAL_DELETE_PHASE=recover run_replica_case TestLiveImmutablePartialDelete recover
    OMNISTORE_NATIVE_E2E_RESTART=1 run_case TestNativeWriteOnceCluster
    echo IMMUTABLE_REQUIRED_REPLICA_PASS
}
