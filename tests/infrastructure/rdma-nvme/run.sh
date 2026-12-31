#!/usr/bin/env bash
set -euo pipefail

work_dir="${1:?usage: run.sh WORK_DIR [1G|8G|12G]}"
disk_size=${2:-8G}
guest_cpus=${OMNISTORE_NVME_GUEST_CPUS:-4}
[[ "$guest_cpus" =~ ^[1-9][0-9]*$ ]]
[[ $# -le 2 && -s "$work_dir/payload/guest.sh" ]]
case "$disk_size" in
    1G|8G|12G) ;;
    *) echo "invalid RDMA lab disk size: $disk_size" >&2; exit 2 ;;
esac

for tool in curl qemu-system-x86_64 qemu-img cloud-localds genisoimage; do
    command -v "$tool" >/dev/null || { echo "[rdma-nvme] missing host tool: $tool" >&2; exit 1; }
done
[[ -c /dev/kvm ]] || { echo "[rdma-nvme] /dev/kvm is required" >&2; exit 1; }
qemu_prefix=()
if [[ ! -r /dev/kvm || ! -w /dev/kvm ]]; then
    sudo -n test -w /dev/kvm || { echo "[rdma-nvme] KVM access is required" >&2; exit 1; }
    qemu_prefix=(sudo -n)
fi

cd "$work_dir"
df -h .

image=noble-server-cloudimg-amd64.img
images=https://cloud-images.ubuntu.com/noble/current
image_cache=${OMNISTORE_NVME_IMAGE_CACHE_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/omnistore/rdma-nvme}
mkdir -p "$image_cache"
image_cache=$(cd "$image_cache" && pwd -P)
curl --fail --location --retry 2 -O "$images/SHA256SUMS"
checksum=$(awk -v file="$image" '$2 == file || $2 == "*" file {print $1}' SHA256SUMS)
[[ "$checksum" =~ ^[[:xdigit:]]{64}$ ]]
cached_image="$image_cache/$checksum-$image"
if [[ ! -f "$cached_image" ]] || ! printf '%s  %s\n' "$checksum" "$cached_image" | sha256sum --check --status; then
    (
        download=$(mktemp "$image_cache/.download.XXXXXX")
        trap 'rm -f -- "$download"' EXIT
        curl --fail --location --retry 2 --output "$download" "$images/$image"
        printf '%s  %s\n' "$checksum" "$download" | sha256sum --check
        mv -f -- "$download" "$cached_image"
    )
fi
printf '%s  %s\n' "$checksum" "$image" >cloud-image-sha256.txt
payload=(-graft-points payload)
if [[ -f "$image_cache/$checksum-linux-modules-extra.deb" ]]; then
    payload+=("cached-linux-modules-extra.deb=$image_cache/$checksum-linux-modules-extra.deb")
fi
genisoimage -quiet -R -V OMNISTORE_LAB -o lab.iso "${payload[@]}"
qemu-img create -f qcow2 -F qcow2 -b "$cached_image" guest.qcow2 12G
disks=()
for node in 0 1 2; do
  disk="nvme-$node.qcow2"
  qemu-img create -f qcow2 "$disk" "$disk_size"
  disks+=( -drive "file=$disk,if=none,id=labnvme$node,format=qcow2,cache=none" -device "nvme,drive=labnvme$node,serial=omnilab$node,addr=0$((node+6))" )
done

cat > user-data <<'CLOUD'
#cloud-config
write_files:
  - path: /usr/local/bin/run-omnistore-lab
    permissions: '0755'
    content: |
      #!/usr/bin/env bash
      set -euo pipefail
      ulimit -c 0
      exec >/dev/console 2>&1
      report_exit() {
        local status=$?
        local diagnostics=/dev/virtio-ports/omnistore.diagnostics
        if [[ -d /lab ]]; then
          if ! [[ -c "$diagnostics" ]] || ! (cd /lab; \
            find . -maxdepth 2 -type f \
              \( -name '*.log' -o -name '*.json' -o -name '*.jsonl' -o -name '*.txt' \) \
              -not -path './monitor-data/*' -print0 \
            | tar -czf - --null -T - >"$diagnostics"); then
            echo 'Failed to send guest diagnostics' >&2
            if (( status == 0 )); then status=1; fi
          fi
        fi
        echo "Guest exited with status $status"
        poweroff
      }
      trap report_exit EXIT
      mkdir /mnt/payload /lab
      mount -o ro /dev/disk/by-label/OMNISTORE_LAB /mnt/payload
      cp -a /mnt/payload/. /lab/
      bash /lab/guest.sh
      echo OMNISTORE_RDMA_NVME_GUEST_PASS
runcmd:
  - [/usr/local/bin/run-omnistore-lab]
CLOUD
printf 'instance-id: omnistore-rdma-nvme\nlocal-hostname: omnistore-rdma-nvme\n' > meta-data
cloud-localds seed.img user-data meta-data
qemu_status=0
rm -f -- guest-artifacts.tar.gz
"${qemu_prefix[@]}" timeout 1000 qemu-system-x86_64 \
  -machine pc,accel=kvm -cpu host -smp "$guest_cpus" -m 8192 -display none -serial stdio \
  -device virtio-serial-pci \
  -chardev file,id=diag,path=guest-artifacts.tar.gz \
  -device virtserialport,chardev=diag,name=omnistore.diagnostics \
  -drive file=guest.qcow2,if=virtio,format=qcow2 \
  -drive file=seed.img,if=virtio,format=raw,readonly=on \
  -drive file=lab.iso,if=virtio,format=raw,readonly=on \
  -nic user,model=e1000 "${disks[@]}" </dev/null 2>&1 | tee guest-console.log || qemu_status=$?
tr -d '\r' < guest-console.log > guest-results.log
artifacts_status=0
if [[ -s guest-artifacts.tar.gz ]]; then
  mkdir -p guest-artifacts
  gzip -t guest-artifacts.tar.gz && tar -xzf guest-artifacts.tar.gz -C guest-artifacts || artifacts_status=$?
else
  echo '[rdma-nvme] guest diagnostics archive was not received' >&2
  artifacts_status=1
fi
if (( qemu_status == 124 )) &&
   grep -qxF RDMA_GUEST_DEPENDENCY_INSTALL_BEGIN guest-results.log &&
   ! grep -qxF RDMA_GUEST_DEPENDENCY_INSTALL_DONE guest-results.log; then
    echo '[rdma-nvme] guest deadline expired while installing dependencies' >&2
fi
(( qemu_status == 0 )) || exit "$qemu_status"
(( artifacts_status == 0 )) || exit "$artifacts_status"
grep -xF 'Guest exited with status 0' guest-results.log
grep -xF OMNISTORE_RDMA_NVME_GUEST_PASS guest-results.log
