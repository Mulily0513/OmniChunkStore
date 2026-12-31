#!/usr/bin/env bash
set -euo pipefail

export DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=l
sed -i -e 's|http://archive.ubuntu.com/ubuntu|https://archive.ubuntu.com/ubuntu|' -e 's|http://security.ubuntu.com/ubuntu|https://archive.ubuntu.com/ubuntu|' /etc/apt/sources.list.d/ubuntu.sources
apt=(apt-get -o Acquire::ForceIPv4=true -o Acquire::Retries=2 -o Acquire::https::Timeout=25 -o Acquire::Languages=none -o Dpkg::Use-Pty=0)
echo RDMA_GUEST_DEPENDENCY_INSTALL_BEGIN
"${apt[@]}" update -q
module_package="linux-modules-extra-$(uname -r)"
module_cache=/lab/cached-linux-modules-extra.deb
if [[ -s "$module_cache" ]]; then
    if read -r digest archive < <(apt-cache show --no-all-versions "$module_package" | awk '
        /^Filename:/ { filename=$2 }
        /^SHA256:/ { digest=$2 }
        END { if (digest && filename) print digest, filename }
    ') && [[ "$digest" =~ ^[[:xdigit:]]{64}$ && "${archive##*/}" =~ ^linux-modules-extra-[A-Za-z0-9._+~-]+_amd64\.deb$ ]] &&
       printf '%s  %s\n' "$digest" "$module_cache" | sha256sum --check --status; then
        install -m 644 "$module_cache" "/var/cache/apt/archives/${archive##*/}"
        echo '[rdma-nvme] kernel module cache verified against Ubuntu APT metadata'
    else
        echo '[rdma-nvme] ignoring cached kernel modules that do not match Ubuntu APT metadata' >&2
    fi
fi
"${apt[@]}" install -y --no-install-recommends "$module_package" iproute2 ibverbs-utils ibverbs-providers rdmacm-utils pciutils jq curl
echo RDMA_GUEST_DEPENDENCY_INSTALL_DONE

interface=$(ip -4 route show default | awk 'NR == 1 {print $5}')
ip_address=$(ip -o -4 addr show dev "$interface" scope global | awk 'NR == 1 {split($4, address, "/"); print address[1]}')
test -n "$ip_address"
modprobe rdma_rxe
rdma link add rxe0 type rxe netdev "$interface"
rdma link show rxe0/1 | grep -E 'state ACTIVE.*physical_state LINK_UP'
ibv_devices | grep -w rxe0
modprobe vfio enable_unsafe_noiommu_mode=1
test "$(cat /sys/module/vfio/parameters/enable_unsafe_noiommu_mode)" = Y
modprobe vfio-pci
echo 2048 > /sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages
test "$(cat /sys/kernel/mm/hugepages/hugepages-2048kB/free_hugepages)" -ge 2048
ulimit -l unlimited

cd /lab
cat versions.txt
export LD_LIBRARY_PATH=/lab/lib
for binary in bin/{chunkserver,monitor,omnistorectl} lib/libomnistore_rdma_native.so; do
    dependencies=$(ldd "$binary" 2>&1) || [[ "$dependencies" == *'not a dynamic executable'* ]]
    if [[ "$dependencies" == *'not found'* ]]; then echo "$dependencies"; exit 1; fi
done

cat >monitor.json <<'JSON'
{"monitors":["monitor1"],"mon_host":["127.0.0.1"],"data_dir":"/lab/monitor-data","log_path":"/lab/monitor.log","log_level":"info","election_master_key":"omnistore_monitor_election"}
JSON
for node in 0 1 2; do
    bdf=$(printf '0000:00:%02x.0' "$((node+6))")
    device="/sys/bus/pci/devices/$bdf"
    grep -Fx 0x010802 "$device/class"
    grep -Fx 0x1b36 "$device/vendor"
    grep -Fx 0x0010 "$device/device"
    echo vfio-pci > "$device/driver_override"
    if [[ -L "$device/driver" ]]; then echo "$bdf" > "$device/driver/unbind"; fi
    echo "$bdf" > /sys/bus/pci/drivers_probe
    test "$(basename "$(readlink "$device/driver")")" = vfio-pci
    lspci -k -s "$bdf"
    mkdir "osd-$node"
    printf '%s\n' "$bdf" >"osd-$node/disk"
    cat >"osd-$node.json" <<JSON
{
  "msg_server_bind_address": "$ip_address",
  "transport": "rdma",
  "rdma_device_name": "rxe0",
  "rdma_device_port": 1,
  "rdma_gid_index": 1,
  "osd_management_address": "127.0.0.1:$((19300+node))",
  "osd_data_dir": "/lab/osd-$node",
  "osd_local_dir": "/lab/osd-$node",
  "bdev_type": "nvme",
  "osd_mem_size_mb": 1024,
  "osd_iobuf_small_pool_count": 2048,
  "osd_iobuf_large_pool_count": 256,
  "log_level": "notice",
  "metrics_port": $((19110+node)),
  "msg_rdma_max_send_sge": 16,
  "msg_rdma_max_send_wr": 1024,
  "msg_rdma_max_recv_wr": 1024,
  "msg_server_per_post_recv_num": 128,
  "msg_client_per_post_recv_num": 128,
  "dma_payload_pool_mb": 128,
  "communication": {"listen": ["rdma"], "replication": {"rpc": "omni", "transport": "rdma"}},
  "tcp_advertise_address": "127.0.0.1",
  "tcp_bind_address": "127.0.0.1",
  "dma_payload_budget_mb": 128,
  "metrics_address": "127.0.0.1"
}
JSON
done
