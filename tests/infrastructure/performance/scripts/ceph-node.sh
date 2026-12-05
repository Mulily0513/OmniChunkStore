#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.
set -Eeuo pipefail

cluster=ceph
config="/etc/ceph/${cluster}.conf"
monmap="/etc/ceph/monmap-${cluster}"
mon_keyring="/etc/ceph/${cluster}.mon.keyring"
admin_keyring="/etc/ceph/${cluster}.client.admin.keyring"
ceph_user="$(id -u ceph 2>/dev/null || echo 167)"
ceph_group="$(id -g ceph 2>/dev/null || echo 167)"

log() {
    echo "[ceph-rados] $*"
}

write_cluster_config() {
    local fsid
    fsid="$(cat /proc/sys/kernel/random/uuid)"
    local memory_mb="${CEPH_OSD_MEMORY_TARGET_MB:-2048}"
    local cache_mb="${CEPH_BLUESTORE_CACHE_MB:-512}"
    local disk_size="${CEPH_OSD_DISK_SIZE:-4G}"
    if [[ ! "$memory_mb" =~ ^[1-9][0-9]*$ || ! "$cache_mb" =~ ^[1-9][0-9]*$ ||
          ! "$disk_size" =~ ^[1-9][0-9]*[GM]$ ]]; then
        log "invalid memory/cache MiB or disk size (use e.g. 4G/24G)"
        return 2
    fi
    if (( cache_mb >= memory_mb )); then
        log "BlueStore cache must leave memory for the OSD and RocksDB"
        return 2
    fi

    cat >"$config" <<EOF
[global]
fsid = ${fsid}
mon initial members = ceph-mon-1,ceph-mon-2,ceph-mon-3
mon host = ${CEPH_MON_HOSTS}
public network = ${CEPH_PUBLIC_NETWORK}
cluster network = ${CEPH_CLUSTER_NETWORK}
ms bind ipv4 = true
auth_cluster_required = cephx
auth_service_required = cephx
auth_client_required = cephx
osd pool default size = 3
osd pool default min size = 3
osd objectstore = bluestore
# Native Ceph dev/test backing file, confined to the run's Named Volume.
# No loop-device allocation, physical-device formatting or full preallocation.
bluestore block size = ${disk_size}
bluestore block create = true
bluestore block preallocate file = false
bluestore compression mode = none
bluestore csum type = crc32c
bluestore cache autotune = false
bluestore cache size = $((cache_mb * 1024 * 1024))
# Match the OmniStore benchmark's disabled OCF data cache. Keep the required
# metadata/RocksDB caches, charged to the same per-OSD container memory limit.
bluestore default buffered read = false
bluestore default buffered write = false
bluestore cache meta ratio = 0.5
bluestore cache kv ratio = 0.46
bluestore cache kv onode ratio = 0.04
osd memory target = $((memory_mb * 1024 * 1024))
osd crush chooseleaf type = 1
mon allow pool delete = true
EOF

    ceph-authtool "$mon_keyring" \
        --create-keyring \
        --gen-key \
        -n mon. \
        --cap mon 'allow *'
    ceph-authtool "$admin_keyring" \
        --create-keyring \
        --gen-key \
        -n client.admin \
        --cap mon 'allow *' \
        --cap osd 'allow *' \
        --cap mgr 'allow *'

    # The initial monitor database is created from the monitor keyring. Import
    # client.admin before monitor mkfs so the first quorum can authenticate
    # admin and create the OSD credentials.
    ceph-authtool "$mon_keyring" --import-keyring "$admin_keyring"

    monmaptool --create \
        --fsid "$fsid" \
        --add ceph-mon-1 "${OMNISTORE_RADOS_MON_1_IP:-172.33.0.21}:3300" \
        --add ceph-mon-2 "${OMNISTORE_RADOS_MON_2_IP:-172.33.0.22}:3300" \
        --add ceph-mon-3 "${OMNISTORE_RADOS_MON_3_IP:-172.33.0.23}:3300" \
        "$monmap"

    chown "$ceph_user:$ceph_group" "$config" "$monmap" "$mon_keyring" "$admin_keyring"
    chmod 0644 "$config" "$monmap"
    chmod 0600 "$mon_keyring" "$admin_keyring"
}

bootstrap() {
    mkdir -p /etc/ceph
    if [[ ! -s "$config" || ! -s "$monmap" || ! -s "$mon_keyring" || ! -s "$admin_keyring" ]]; then
        write_cluster_config
    fi
    log "three-monitor, three-OSD Ceph configuration is ready"
}

wait_for_quorum() {
    local attempt
    for attempt in $(seq 1 "${CEPH_QUORUM_TIMEOUT_SEC:-120}"); do
        if ceph --conf "$config" --name client.admin --keyring "$admin_keyring" -s >/dev/null 2>&1; then
            return 0
        fi
        sleep 1
    done
    log "Ceph monitor quorum was not established"
    ceph --conf "$config" --name client.admin --keyring "$admin_keyring" -s || true
    return 1
}

start_monitor() {
    local node_name="${CEPH_NODE_NAME:?CEPH_NODE_NAME is required}"
    local mon_ip="${CEPH_MON_IP:?CEPH_MON_IP is required}"
    local mon_data="/var/lib/ceph/mon/${cluster}-${node_name}"
    local daemon_opts=(
        --cluster "$cluster"
        --setuser ceph
        --setgroup ceph
        --default-log-to-stderr=true
        --default-log-to-file=false
        --err-to-stderr=true
    )

    mkdir -p "$mon_data" /run/ceph
    chown "$ceph_user:$ceph_group" /run/ceph
    chown -R "$ceph_user:$ceph_group" /var/lib/ceph
    if [[ ! -f "$mon_data/keyring" ]]; then
        ceph-mon --cluster "$cluster" --mkfs \
            -i "$node_name" \
            --monmap "$monmap" \
            --keyring "$mon_keyring" \
            --mon-data "$mon_data"
        chown -R "$ceph_user:$ceph_group" "$mon_data"
    fi

    log "starting ${node_name}"
    exec ceph-mon "${daemon_opts[@]}" \
        --foreground \
        -i "$node_name" \
        --mon-data "$mon_data" \
        --public-addr "${mon_ip}:3300"
}

start_osd() {
    local osd_id="${CEPH_OSD_ID:?CEPH_OSD_ID is required}"
    local osd_data="/var/lib/ceph/osd/${cluster}-${osd_id}"

    wait_for_quorum
    mkdir -p "$osd_data" /run/ceph
    chown "$ceph_user:$ceph_group" /run/ceph
    chown -R "$ceph_user:$ceph_group" /var/lib/ceph

    if [[ -f "$osd_data/type" && "$(cat "$osd_data/type")" != bluestore ]]; then
        log "refusing to reuse a non-BlueStore OSD; use a fresh test project"
        return 1
    fi
    if [[ ! -f "$osd_data/type" ]]; then
        local osd_uuid secret_file secret
        # Persist identity/credentials before registering; retrying an
        # interrupted mkfs uses the same UUID/key rather than another OSD.
        if [[ ! -s "$osd_data/fsid" ]]; then
            cat /proc/sys/kernel/random/uuid >"$osd_data/fsid"
        fi
        osd_uuid="$(cat "$osd_data/fsid")"
        if [[ ! -s "$osd_data/keyring" ]]; then
            ceph-authtool "$osd_data/keyring" --create-keyring --gen-key -n "osd.${osd_id}"
        fi
        secret="$(ceph-authtool "$osd_data/keyring" -n "osd.${osd_id}" --print-key)"
        secret_file="$(mktemp "$osd_data/.new-osd.XXXXXX")"
        chmod 0600 "$secret_file"
        printf '{"cephx_secret":"%s"}\n' "$secret" >"$secret_file"
        local allocated_id rc=0
        allocated_id="$(ceph --conf "$config" --name client.admin --keyring "$admin_keyring" \
            osd new "$osd_uuid" "$osd_id" -i "$secret_file")" || rc=$?
        rm -f -- "$secret_file"
        (( rc == 0 )) || return "$rc"
        [[ "$allocated_id" == "$osd_id" ]] || { log "Monitor returned unexpected OSD ID"; return 1; }
        chown -R "$ceph_user:$ceph_group" "$osd_data"
        ceph-osd --conf "$config" --osd-data "$osd_data" --mkfs \
            --osd-objectstore bluestore --osd-uuid "$osd_uuid" -i "$osd_id"
        [[ "$(cat "$osd_data/type")" == bluestore ]]
        chown -R "$ceph_user:$ceph_group" "$osd_data"
    fi

    log "starting OSD ${osd_id}"
    exec ceph-osd \
        --cluster "$cluster" \
        --foreground \
        --setuser ceph \
        --setgroup ceph \
        --default-log-to-stderr=true \
        --default-log-to-file=false \
        --err-to-stderr=true \
        -i "$osd_id" \
        --osd-data "$osd_data"
}

case "${1:-}" in
    bootstrap)
        bootstrap
        ;;
    monitor)
        start_monitor
        ;;
    osd)
        start_osd
        ;;
    *)
        echo "usage: $0 {bootstrap|monitor|osd}" >&2
        exit 2
        ;;
esac
