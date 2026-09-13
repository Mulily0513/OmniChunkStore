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
osd pool default min size = 2
osd objectstore = filestore
osd journal size = 512
osd crush chooseleaf type = 1
# FileStore stores object names as filesystem paths. Docker Desktop's backing
# filesystem cannot represent Ceph's default 2048-byte object name limit.
# JuiceFS object names are well below this limit, so keep the RADOS baseline
# within the FileStore/filesystem limit instead of allowing OSD startup to fail.
osd max object name len = 255
osd max object namespace len = 255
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
        --cap osd 'allow *'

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

    mkdir -p "$mon_data"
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
    mkdir -p "$osd_data"
    chown -R "$ceph_user:$ceph_group" /var/lib/ceph

    if [[ ! -f "$osd_data/keyring" ]]; then
        ceph --conf "$config" --name client.admin --keyring "$admin_keyring" \
            auth get-or-create "osd.${osd_id}" \
            mon 'allow profile osd' \
            osd 'allow *' \
            mgr 'allow profile osd' \
            -o "$osd_data/keyring"
        ceph-osd --conf "$config" --osd-data "$osd_data" --mkfs -i "$osd_id"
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
