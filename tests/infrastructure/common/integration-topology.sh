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

verify_mutable_apply() {
    local topology=$1 output=$2 scrape=$3
    local pool osd deadline sample
    pool=$(jq -er '.pool_id' "$topology") || return
    for osd in $(jq -er '.osds[].id' "$topology"); do
        sample="$output-$osd.prom.log"
        deadline=$((SECONDS+30))
        until "$scrape" "$osd" >"$sample" && awk -v pool="$pool" -v count="$integration_pgs" -v osd="$osd" '
            $1 == "omnistore_chunkserver_raft_latency_seconds_count{result=\"ok\",stage=\"apply\"}" {
                applied = $2
            }
            $1 ~ /^omnistore_chunkserver_raft_pg_apply_lag\{/ && index($1, "pool_id=\"" pool "\"") {
                if ($2 == 0 && match($1, /pg_id="[0-9]+"/)) ready[substr($1, RSTART+7, RLENGTH-8)] = 1
            }
            END {
                if (applied < count) exit 1
                for (pg = 0; pg < count; pg++) if (!(pg in ready)) exit 1
                printf "[integration] Mutable OSD %s pool %s: %d/%d PGs applied through their local commit, successful applies=%d\n", osd, pool, count, count, applied
            }' "$sample"; do
            if (( SECONDS >= deadline )); then
                echo "[integration] Mutable OSD $osd did not converge; last metrics: $sample" >&2
                return 1
            fi
            sleep 1
        done
    done
}

create_integration_isolation_pool() {
    local pg_map=$1 attempt pool
    shift
    "$@" pool create --name mixed-isolation --mode immutable --failure-domain osd \
        --pg-count "$integration_pgs" --pg-size "$integration_replicas" >&2 || return
    for attempt in {1..40}; do
        if "$@" pg list --output json >"$pg_map" && pool=$(jq -er \
            --argjson count "$integration_pgs" --argjson replicas "$integration_replicas" '
              (.pools | to_entries | map(select(.value == "mixed-isolation"))) as $matches |
              select(($matches | length) == 1) | $matches[0].key as $id | .pgs[$id] as $map |
              select($map.replication.replicas == $replicas and $map.replication.write_acks == $replicas and
                     ($map.pi | length) == $count and all($map.pi[]; .mode == 1 and .state == 2)) | $id
            ' "$pg_map"); then
            printf '%s\n' "$pool"
            return 0
        fi
        sleep 1
    done
    cat "$pg_map" >&2
    return 1
}
