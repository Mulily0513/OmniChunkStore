#!/usr/bin/env bash
set -euo pipefail

repo=/workspace/OmniChunkStore
deps_dir="${OMNISTORE_DEPS_INSTALL_DIR:-$repo/build/deps_install}"
bash "$repo/tests/infrastructure/rdma-nvme/build.sh"
export GOTOOLCHAIN=local
export LD_LIBRARY_PATH="/output/lib:$deps_dir/lib:$deps_dir/lib64"
cd /workspace/juicefs
printf 'JuiceFS %s\n' "$(git rev-parse HEAD)" >>/output/versions.txt
CGO_ENABLED=1 CGO_LDFLAGS=-L/output/lib go build -mod=readonly -p 4 -tags omnistore_rdma -o /output/bin/juicefs .
bash "$repo/tests/infrastructure/rdma-nvme/bundle-libs.sh" /output/bin/juicefs
