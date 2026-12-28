integration_shards=${OMNISTORE_NODE_TEST_SHARDS:-2}
integration_pgs=8
integration_replicas=3
integration_mutable_disk_size=12G
if [[ ! "$integration_shards" =~ ^[1-4]$ ]]; then
    echo 'OMNISTORE_NODE_TEST_SHARDS must be between 1 and 4 for Integration' >&2
    return 2
fi

verify_integration_topology() {
    local pool=$1 mode=$2 transport=$3 pg_map=$4 osd_map=$5 mode_id=0
    if [[ "$mode" == immutable ]]; then mode_id=1; fi
    jq -en --arg pool "$pool" --argjson mode "$mode_id" --argjson transport "$transport" \
        --argjson shards "$integration_shards" --argjson count "$integration_pgs" \
        --argjson replicas "$integration_replicas" --slurpfile pg "$pg_map" --slurpfile osd "$osd_map" '
        [range(0; $shards)] as $shardIDs |
        $pg[0].pgs[$pool] as $placement | ($placement.pi // []) as $pgs |
        ($osd[0].osds | sort_by(.osdid)) as $osds | ($osds | map(.osdid)) as $ids |
        if ($ids | length) == $replicas and ($ids | unique | length) == $replicas and
           all($osds[]; .isup and .isin and
               (.sharded_ports | keys | map(tonumber) | sort) == $shardIDs and
               ([.sharded_ports[] | (.coreid // 0)] | unique | length) == $shards and
               all(.sharded_ports[]; [.endpoints[].transport] == [$transport] and
                   all(.endpoints[]; (.address | length) > 0 and .port > 0))) and
           ($pgs | map(.pgid // 0) | sort) == [range(0; $count)] and
           all($pgs[]; (.mode // 0) == $mode and .state == 2 and (.osdid | sort) == $ids) and
           (($pgs | group_by(.coreindex // 0) | map((.[0].coreindex // 0))) == $shardIDs) and
           all(($pgs | group_by(.coreindex // 0))[]; length >= 2) and
           ($mode == 0 or ($placement.replication.replicas == $replicas and $placement.replication.write_acks == $replicas))
        then {pool_id: ($pool | tonumber), mode: $mode, transport: $transport,
              pgs_by_shard: ($pgs | group_by(.coreindex // 0) | map({shard: (.[0].coreindex // 0), pgs: map(.pgid // 0)})),
              osds: ($osds | map({id: .osdid, shards: .sharded_ports}))}
        else error("unexpected live PG/OSD topology") end'
}
