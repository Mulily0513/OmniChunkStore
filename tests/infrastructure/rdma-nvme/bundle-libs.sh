#!/usr/bin/env bash
set -euo pipefail

for binary in "$@"; do
    dependencies=$(ldd "$binary" 2>&1) || [[ "$dependencies" == *'not a dynamic executable'* ]]
    if [[ "$dependencies" == *'not found'* ]]; then echo "$dependencies"; exit 1; fi
    while read -r library; do
        case "${library##*/}" in
            libomnistore_rdma_native.so|ld-linux*|libc.so.*|libm.so.*|libmvec.so.*|libpthread.so.*|libdl.so.*|librt.so.*|libresolv.so.*|libanl.so.*|libutil.so.*|libibverbs.so.*|librdmacm.so.*|libmlx5.so.*|libnl-*.so.*|libstdc++.so.*|libgcc_s.so.*|libcrypto.so.*|libssl.so.*) continue ;;
        esac
        [[ ! "$library" -ef "/output/lib/${library##*/}" ]] || continue
        install -m 755 "$library" "/output/lib/${library##*/}"
    done < <(awk '$2 == "=>" && $3 ~ /^\// {print $3}' <<< "$dependencies")
done
