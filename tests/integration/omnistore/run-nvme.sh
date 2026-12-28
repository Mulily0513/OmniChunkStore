#!/usr/bin/env bash
set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
lab="$repo/tests/infrastructure/rdma-nvme"
work_dir="${OMNISTORE_NVME_WORK_DIR:-}"
if [[ -z "$work_dir" ]]; then
    results="${OMNISTORE_TEST_RESULTS_DIR:-$repo/tests/results}"
    mkdir -p "$results"
    work_dir="$(mktemp -d "$results/rdma-nvme.XXXXXX")"
    mkdir "$work_dir/payload"
    echo "[rdma-nvme] build and guest logs: $work_dir"
    docker build --tag omnistore-nvme-test \
        --file "$repo/deploy/docker/images/omnistore-build.Dockerfile" "$repo/deploy/docker"
    docker run --rm \
        -e "GOPROXY=${GOPROXY:-https://proxy.golang.org,direct}" \
        -e OMNISTORE_DEPS_INSTALL_DIR=/workspace/.cache/omnistore-deps \
        -v "${OMNISTORE_TEST_DEPS_VOLUME:-omnistorage_omnistore-deps}:/workspace/.cache/omnistore-deps" \
        -v "${OMNISTORE_TEST_GO_MOD_CACHE_VOLUME:-omnistorage_go-mod-cache}:/go/pkg/mod" \
        -v "${OMNISTORE_TEST_GO_BUILD_CACHE_VOLUME:-omnistorage_go-build-cache}:/root/.cache/go-build" \
        -v "$repo:/workspace/OmniChunkStore" -v "$work_dir/payload:/output" \
        omnistore-nvme-test bash -ec '
            git config --global --add safe.directory /workspace/OmniChunkStore
            cd /workspace/OmniChunkStore
            bash tests/infrastructure/rdma-nvme/build.sh
            cd tests/integration/omnistore/sdk/go
            CGO_ENABLED=1 CGO_LDFLAGS=-L/output/lib LD_LIBRARY_PATH=/output/lib \
                go test -mod=readonly -c -tags "integration omnistore_rdma" -o /output/bin/native-sdk-test .
        ' >"$work_dir/build.log" 2>&1 || { tail -100 "$work_dir/build.log"; exit 1; }
fi

test -x "$work_dir/payload/bin/native-sdk-test"
install -m 644 "$lab"/{prepare-guest,cluster,with-cluster}.sh "$work_dir/payload/"
cat >"$work_dir/payload/guest.sh" <<'GUEST'
#!/usr/bin/env bash
set -euo pipefail
bash /lab/with-cluster.sh bash -ec '
    export OMNISTORE_E2E_MONITORS=127.0.0.1:3333 OMNISTORE_E2E_DATA_TRANSPORT=rdma
    export OMNISTORE_NATIVE_E2E_REFERENCES=/lab/native-refs.json OMNISTORE_E2E_REQUIRE_SPLIT=1
    export OMNISTORE_NATIVE_E2E_POOL_ID="$(cat /lab/pool-id)"
    /lab/bin/native-sdk-test -test.v -test.run "^TestNativeWriteOnceCluster$" -test.timeout 150s
'
GUEST
bash "$lab/run.sh" "$work_dir"
grep -F -- '--- PASS: TestNativeWriteOnceCluster' "$work_dir/guest-results.log"
