run_disk_corruption_scenario() {
    OMNISTORE_TEST_CORRUPTION_PHASE=prepare run_replica_case TestLiveImmutableCorruptReplica before
    kill_replicas 3
    mutate_replica_disk damage | tee "$result_dir/disk-damage.log"
    restart_replicas 3
    OMNISTORE_TEST_CORRUPTION_PHASE=damaged run_replica_case TestLiveImmutableCorruptReplica damaged
    kill_replicas 3
    mutate_replica_disk restore | tee "$result_dir/disk-restore.log"
    restart_replicas 3
    OMNISTORE_TEST_CORRUPTION_PHASE=restored run_replica_case TestLiveImmutableCorruptReplica restored
    echo IMMUTABLE_DISK_CORRUPTION_PASS
}
