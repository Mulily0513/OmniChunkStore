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

payload="$work_dir/payload"
aws --version
cp -a "$(dirname "$(readlink -f "$(command -v aws)")")" "$payload/aws-cli-v2"
install -m 644 "$repo"/.github/juicefs-nvme/{guest,juicefs-guest,juicefs-smoke}.sh "$payload/"
install -m 644 "$repo"/tests/infrastructure/rdma-nvme/{prepare-guest,cluster,with-cluster}.sh "$payload/"
bash "$repo/tests/infrastructure/rdma-nvme/run.sh" "$work_dir"
grep -xF '[juicefs] FUSE passed' "$work_dir/guest-results.log"
grep -xF '[juicefs] Gateway passed' "$work_dir/guest-results.log"
