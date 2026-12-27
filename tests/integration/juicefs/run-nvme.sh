#!/usr/bin/env bash
set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
for tool in aws qemu-system-x86_64 qemu-img cloud-localds genisoimage; do
    command -v "$tool" >/dev/null || { echo "[juicefs] missing host tool: $tool" >&2; exit 1; }
done
[[ -c /dev/kvm ]] || { echo "[juicefs] /dev/kvm is required" >&2; exit 1; }
qemu_prefix=()
if [[ ! -r /dev/kvm || ! -w /dev/kvm ]]; then
    sudo -n test -w /dev/kvm || { echo "[juicefs] KVM access is required" >&2; exit 1; }
    qemu_prefix=(sudo -n)
fi

work_dir="${JUICEFS_NVME_WORK_DIR:-}"
if [[ -z "$work_dir" ]]; then
    work_dir="$(mktemp -d)"
    echo "[juicefs] NVMe build and guest logs: $work_dir"
    mkdir -p "$work_dir/payload"
    export JUICEFS_COMMIT="${JUICEFS_COMMIT:-25de0a8cde8fdd133827c7ee43cd57699694e01d}"
    source "$repo/deploy/docker/juicefs/prepare.sh"
    prepare_juicefs_checkout
    docker build -t juicefs-nvme-build -f "$repo/deploy/docker/images/omnistore-build.Dockerfile" "$repo/deploy/docker"
    build_options=(-e "GOPROXY=${GOPROXY:-https://proxy.golang.org,direct}"
                   -e GOMODCACHE=/go/pkg/mod -e GOCACHE=/root/.cache/go-build
                   -v "${OMNISTORE_TEST_GO_MOD_CACHE_VOLUME:-omnistorage_go-mod-cache}:/go/pkg/mod"
                   -v "${OMNISTORE_TEST_GO_BUILD_CACHE_VOLUME:-omnistorage_go-build-cache}:/root/.cache/go-build")
    if [[ -n "${OMNISTORE_TEST_DEPS_VOLUME:-}" ]]; then
        build_options+=(-v "$OMNISTORE_TEST_DEPS_VOLUME:/workspace/.cache/omnistore-deps"
                        -e OMNISTORE_DEPS_INSTALL_DIR=/workspace/.cache/omnistore-deps)
    fi
    docker run --rm "${build_options[@]}" -v "$(dirname "$repo"):/workspace" -v "$work_dir/payload:/output" \
        juicefs-nvme-build bash -ec '
            git config --global --add safe.directory /workspace/OmniChunkStore
            git config --global --add safe.directory /workspace/juicefs
            bash /workspace/OmniChunkStore/.github/juicefs-nvme/build.sh
        ' >"$work_dir/build.log" 2>&1 || { tail -100 "$work_dir/build.log"; exit 1; }
fi

cd "$work_dir"
df -h .
aws --version
cp -a "$(dirname "$(readlink -f "$(command -v aws)")")" payload/aws-cli-v2
install -m 644 "$repo"/.github/juicefs-nvme/{guest,juicefs-cluster,juicefs-smoke}.sh payload/
genisoimage -quiet -R -V JUICEFS_LAB -o lab.iso payload

image=noble-server-cloudimg-amd64.img
images=https://cloud-images.ubuntu.com/noble/current
curl --fail --location --retry 2 -O "$images/SHA256SUMS" -O "$images/$image"
awk -v file="$image" '$2 == file || $2 == "*" file' SHA256SUMS | sha256sum --check
qemu-img create -f qcow2 -F qcow2 -b "$image" guest.qcow2 12G
disks=()
for node in 0 1 2; do
  disk="nvme-$node.raw"
  truncate -s 8G "$disk"
  disks+=( -drive "file=$disk,if=none,id=labnvme$node,format=raw,cache=none" -device "nvme,drive=labnvme$node,serial=omnilab$node,addr=0$((node+6))" )
done

cat > user-data <<'CLOUD'
#cloud-config
write_files:
  - path: /usr/local/bin/run-juicefs-lab
    permissions: '0755'
    content: |
      #!/usr/bin/env bash
      set -euo pipefail
      ulimit -c 0
      exec >/dev/console 2>&1
      trap 'status=$?; echo "Guest exited with status $status"; poweroff' EXIT
      mkdir /mnt/payload /lab
      mount -o ro /dev/disk/by-label/JUICEFS_LAB /mnt/payload
      cp -a /mnt/payload/. /lab/
      bash /lab/guest.sh
      echo JUICEFS_RDMA_NVME_E2E_PASS
runcmd:
  - [/usr/local/bin/run-juicefs-lab]
CLOUD
printf 'instance-id: juicefs-rdma-nvme\nlocal-hostname: juicefs-rdma-nvme\n' > meta-data
cloud-localds seed.img user-data meta-data
"${qemu_prefix[@]}" timeout 1000 qemu-system-x86_64 \
  -machine pc,accel=kvm -cpu host -smp 4 -m 8192 -display none -serial stdio \
  -drive file=guest.qcow2,if=virtio,format=qcow2 \
  -drive file=seed.img,if=virtio,format=raw,readonly=on \
  -drive file=lab.iso,if=virtio,format=raw,readonly=on \
  -nic user,model=e1000 "${disks[@]}" </dev/null 2>&1 | tee guest-console.log
tr -d '\r' < guest-console.log > guest-results.log
grep -xF '[juicefs] FUSE passed' guest-results.log
grep -xF '[juicefs] Gateway passed' guest-results.log
grep -xF JUICEFS_RDMA_NVME_E2E_PASS guest-results.log
