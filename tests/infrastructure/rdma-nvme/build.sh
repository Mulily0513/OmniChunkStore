#!/usr/bin/env bash
set -euo pipefail

export CMAKE_BUILD_PARALLEL_LEVEL=4 GOTOOLCHAIN=local
cd /workspace/OmniChunkStore
mkdir -p /output/{bin,lib}
printf 'OmniChunkStore %s\n' "$(git rev-parse HEAD)" >/output/versions.txt
deps_dir="${OMNISTORE_DEPS_INSTALL_DIR:-$PWD/build/deps_install}"
make deps DEPS_BUILD_DIR=build OMNISTORE_DEPS_INSTALL_DIR="$deps_dir"
cmake -S . -B build -U "pkgcfg_lib_spdk_*" -U "spdk_*" -DDEPS_INSTALL_DIR="$deps_dir" -DCMAKE_BUILD_TYPE=Release -DOMNISTORE_BUILD_GO=OFF \
    -DOMNISTORE_DEPS_ONLY=OFF -DOMNISTORE_DEPS_SKIP_BUILD=ON
mapfile -t unit_targets < <(bash tests/unit.sh --targets)
cmake --build build --target omnistore-chunkserver omnistore_rdma_native "${unit_targets[@]}"
export LD_LIBRARY_PATH="$deps_dir/lib:$deps_dir/lib64"
bash tests/unit.sh
make monitor omnistorectl
install -m 755 build/bin/{chunkserver,monitor,omnistorectl} /output/bin/
native="$PWD/build/src/chunkserver/transport/rdma"
install -m 755 "$native/libomnistore_rdma_native.so" /output/lib/
export LD_LIBRARY_PATH="/output/lib:$LD_LIBRARY_PATH"
bash tests/infrastructure/rdma-nvme/bundle-libs.sh /output/bin/* /output/lib/libomnistore_rdma_native.so
