run_required_replica_scenario() {
    run_case TestNativeWriteOnceCluster
    verify_replica_contents baseline
    echo '[robustness] stop required replica OSD 3: no Put may report success'
    kill_replicas 3
    OMNISTORE_IMMUTABLE_UNAVAILABLE_CHECK=1 run_case TestDockerImmutableUnavailable

    echo '[robustness] crash remaining OSDs and restart all three with the same volumes'
    kill_replicas 1 2
    restart_replicas
    verify_replica_contents recovered
    OMNISTORE_NATIVE_E2E_RESTART=1 run_case TestNativeWriteOnceCluster
    echo IMMUTABLE_REQUIRED_REPLICA_PASS
}
