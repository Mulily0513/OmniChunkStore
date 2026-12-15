#!/usr/bin/env bash
set -euo pipefail

export CMAKE_BUILD_PARALLEL_LEVEL=4 GOTOOLCHAIN=local
cd /workspace/OmniChunkStore
mkdir -p /output/{bin,lib}
printf 'OmniChunkStore %s\nJuiceFS %s\n' "$(git rev-parse HEAD)" "$(git -C ../juicefs rev-parse HEAD)" >/output/versions.txt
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
export LD_LIBRARY_PATH="$native:$LD_LIBRARY_PATH"
cd /workspace/juicefs
CGO_ENABLED=1 CGO_LDFLAGS=-L/output/lib go build -mod=readonly -p 4 -tags omnistore_rdma -o /output/bin/juicefs .

for binary in /output/bin/* /output/lib/libomnistore_rdma_native.so; do
    dependencies=$(ldd "$binary" 2>&1) || [[ "$dependencies" == *'not a dynamic executable'* ]]
    if [[ "$dependencies" == *'not found'* ]]; then echo "$dependencies"; exit 1; fi
    while read -r library; do
        case "${library##*/}" in
            libomnistore_rdma_native.so|ld-linux*|libc.so.*|libm.so.*|libmvec.so.*|libpthread.so.*|libdl.so.*|librt.so.*|libresolv.so.*|libanl.so.*|libutil.so.*|libibverbs.so.*|librdmacm.so.*|libmlx5.so.*|libnl-*.so.*|libstdc++.so.*|libgcc_s.so.*|libcrypto.so.*|libssl.so.*) continue ;;
        esac
        install -m 755 "$library" "/output/lib/${library##*/}"
    done < <(awk '$2 == "=>" && $3 ~ /^\// {print $3}' <<< "$dependencies")
done
