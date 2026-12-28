#!/usr/bin/env bash
set -euo pipefail

pool_mode=${1:-immutable}
case "$pool_mode" in
    mutable) test_name=TestDockerClusterGoSDK ;;
    immutable) test_name=TestNativeWriteOnceCluster ;;
    *) echo "usage: $0 [mutable|immutable]" >&2; exit 2 ;;
esac
scenario=${2:-}
fault=${3:-}
case "$scenario:$fault" in
    :|replica-smoke:|majority-loss:|rdma-lifecycle:|write-interrupt:|capacity:|disk-corruption:|workload:process-kill|workload:process-stop|workload:pause-resume|workload:storage-restart) ;;
    *) echo "unsupported RDMA lab combination: $pool_mode:$scenario" >&2; exit 2 ;;
esac
if [[ ( "$scenario" == rdma-lifecycle || "$scenario" == majority-loss ) && "$pool_mode" != mutable ]]; then
    echo "$scenario uses the Mutable probe fixture" >&2
    exit 2
fi
if [[ ( "$scenario" == write-interrupt || "$scenario" == capacity || "$scenario" == disk-corruption ) && "$pool_mode" != immutable ]]; then
    echo "$scenario requires Immutable Replication(3,3)" >&2
    exit 2
fi
lab="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(cd "$lab/../../.." && pwd)"
work_dir="${OMNISTORE_NVME_WORK_DIR:-}"
server_ack_failpoint=${OMNISTORE_NVME_SERVER_ACK_FAILPOINT:-0}
if [[ "$server_ack_failpoint" == 1 ]]; then
    if [[ "$scenario" != write-interrupt || -z "$work_dir" ]] ||
        ! grep -aqF TEST_OMNI_RDMA_DROP_WRITE_ACK "$work_dir/payload/bin/chunkserver"; then
        echo 'server ACK fault requires write-interrupt with a dedicated, patched NVMe payload' >&2
        exit 2
    fi
fi
if [[ -z "$work_dir" ]]; then
    results="${OMNISTORE_TEST_RESULTS_DIR:-$repo/tests/results}"
    mkdir -p "$results"
    work_dir="$(mktemp -d "$results/rdma-nvme-${scenario:-integration}-$pool_mode.XXXXXX")"
    mkdir "$work_dir/payload"
    if [[ "${OMNISTORE_NVME_KEEP_DISKS:-0}" != 1 ]]; then
        remove_guest_disks() {
            rm -f -- "$work_dir/guest.qcow2" "$work_dir/nvme-0.raw" "$work_dir/nvme-1.raw" \
                "$work_dir/nvme-2.raw" "$work_dir/lab.iso" "$work_dir/seed.img"
        }
        trap remove_guest_disks EXIT
    fi
    echo "[rdma-nvme] build and guest logs: $work_dir"
    docker build --tag omnistore-nvme-test \
        --file "$repo/deploy/docker/images/omnistore-build.Dockerfile" "$repo/deploy/docker"
    docker run --rm \
        -e "GOPROXY=${GOPROXY:-https://proxy.golang.org,direct}" \
        -e GOMODCACHE=/go/pkg/mod \
        -e OMNISTORE_DEPS_INSTALL_DIR=/workspace/.cache/omnistore-deps \
        -v "${OMNISTORE_TEST_DEPS_VOLUME:-omnistorage_omnistore-deps}:/workspace/.cache/omnistore-deps" \
        -v "${OMNISTORE_TEST_GO_MOD_CACHE_VOLUME:-omnistorage_go-mod-cache}:/go/pkg/mod" \
        -v "${OMNISTORE_TEST_GO_BUILD_CACHE_VOLUME:-omnistorage_go-build-cache}:/root/.cache/go-build" \
        -v "$repo:/workspace/OmniChunkStore" -v "$work_dir/payload:/output" \
        -e "OMNISTORE_NVME_SCENARIO=$scenario" \
        -e "OMNISTORE_NVME_POOL_MODE=$pool_mode" \
        omnistore-nvme-test bash -ec '
            git config --global --add safe.directory /workspace/OmniChunkStore
            cd /workspace/OmniChunkStore
            bash tests/infrastructure/rdma-nvme/build.sh
            cd tests/integration/sdk/go
            CGO_ENABLED=1 CGO_LDFLAGS=-L/output/lib LD_LIBRARY_PATH=/output/lib \
                go test -mod=readonly -c -tags "integration omnistore_rdma" -o /output/bin/native-sdk-test .
            if [[ "$OMNISTORE_NVME_POOL_MODE" == immutable && "$OMNISTORE_NVME_SCENARIO" != workload ]]; then
                cd /workspace/OmniChunkStore/sdk/go
                CGO_ENABLED=1 CGO_LDFLAGS=-L/output/lib LD_LIBRARY_PATH=/output/lib \
                    go test -mod=readonly -c -tags "integration omnistore_rdma" -o /output/bin/replica-contents-test .
            fi
            if [[ "$OMNISTORE_NVME_SCENARIO" == workload ]]; then
                cd /workspace/OmniChunkStore/tests/robustness
                CGO_ENABLED=1 CGO_LDFLAGS=-L/output/lib LD_LIBRARY_PATH=/output/lib \
                    go build -mod=readonly -tags omnistore_rdma -o /output/bin/robustness-traffic ./traffic
            fi
            if [[ "$OMNISTORE_NVME_SCENARIO" == rdma-lifecycle ]]; then
                cd /workspace/OmniChunkStore/sdk/go
                CGO_ENABLED=1 CGO_LDFLAGS=-L/output/lib LD_LIBRARY_PATH=/output/lib \
                    go test -mod=readonly -c -tags omnistore_rdma -o /output/bin/rdma-lifecycle-test ./internal/transport/datardma
            fi
        ' >"$work_dir/build.log" 2>&1 || { tail -100 "$work_dir/build.log"; exit 1; }
fi

test -x "$work_dir/payload/bin/native-sdk-test"
if [[ "$pool_mode" == immutable && "$scenario" != workload ]]; then
    test -x "$work_dir/payload/bin/replica-contents-test"
fi
install -m 644 "$lab"/{prepare-guest,cluster,with-cluster}.sh "$work_dir/payload/"
if [[ -n "$scenario" ]]; then
    install -m 644 "$repo/tests/robustness/"{replica-smoke-nvme,mutable/leader-failover-scenario,immutable/required-replica-scenario}.sh "$work_dir/payload/"
    if [[ "$scenario" == disk-corruption ]]; then
        install -m 644 "$repo/tests/robustness/"{immutable/disk-corruption-scenario.sh,fault/immutable-disk-byte.py} "$work_dir/payload/"
    fi
    if [[ "$scenario" == rdma-lifecycle ]]; then
        test -x "$work_dir/payload/bin/rdma-lifecycle-test"
        install -m 644 "$repo/tests/robustness/fault/rdma-lifecycle.sh" "$work_dir/payload/"
    fi
    if [[ "$scenario" == write-interrupt ]]; then
        install -m 644 "$repo/tests/robustness/fault/rdma-write-interrupt.sh" "$work_dir/payload/"
    fi
    if [[ "$scenario" == workload ]]; then
        test -x "$work_dir/payload/bin/robustness-traffic"
        install -D -m 644 "$repo/tests/robustness/execute.sh" "$work_dir/payload/robustness/execute.sh"
        install -D -m 644 "$repo/tests/robustness/report/report.sh" "$work_dir/payload/robustness/report/report.sh"
    fi
    {
        printf '#!/usr/bin/env bash\nset -euo pipefail\nexport OMNISTORE_NVME_POOL_MODE=%s\n' "$pool_mode"
        printf 'export OMNISTORE_ROBUSTNESS_GUEST_FAULT=%s\n' "$fault"
        if [[ "$scenario" == disk-corruption ]]; then
            printf 'export OMNISTORE_TEST_REPLICA_CORRUPTION=1\n'
        fi
        if [[ "$scenario" == majority-loss ]]; then
            printf 'export OMNISTORE_TEST_MUTABLE_MAJORITY_LOSS=1\n'
        fi
        if [[ "$scenario" == capacity ]]; then
            printf 'export OMNISTORE_TEST_NVME_CAPACITY=1\n'
        fi
        if [[ "$server_ack_failpoint" == 1 ]]; then
            printf 'export OMNISTORE_NVME_SERVER_ACK_FAILPOINT=1\n'
        fi
        duration=${OMNISTORE_ROBUSTNESS_WORKLOAD_DURATION:-90s}
        [[ "$duration" =~ ^[0-9]+(ms|s|m)$ ]]
        printf 'export OMNISTORE_ROBUSTNESS_WORKLOAD_DURATION=%s\n' "$duration"
        printf 'source /lab/prepare-guest.sh\n'
        if [[ "$scenario" == rdma-lifecycle || "$scenario" == write-interrupt ]]; then
            printf 'bash /lab/cluster.sh %s\n' "$scenario"
        else
            printf 'bash /lab/cluster.sh replica-smoke\n'
        fi
    } >"$work_dir/payload/guest.sh"
    if [[ "$scenario" == disk-corruption ]]; then
        bash "$lab/run.sh" "$work_dir" 1G
        grep -xF IMMUTABLE_DISK_CORRUPTION_PASS "$work_dir/guest-results.log"
        exit
    fi
    if [[ "$scenario" == capacity ]]; then
        bash "$lab/run.sh" "$work_dir" 1G
        grep -xF RDMA_CAPACITY_PASS "$work_dir/guest-results.log"
        exit
    fi
    bash "$lab/run.sh" "$work_dir"
    if [[ "$scenario" == workload ]]; then
        grep -xF RDMA_ROBUSTNESS_WORKLOAD_PASS "$work_dir/guest-results.log"
        exit
    fi
    if [[ "$scenario" == rdma-lifecycle ]]; then
        grep -xF RDMA_LIFECYCLE_PASS "$work_dir/guest-results.log"
        exit
    fi
    if [[ "$scenario" == write-interrupt ]]; then
        if [[ "$server_ack_failpoint" == 1 ]]; then
            grep -xF RDMA_WRITE_SERVER_ACK_LOSS_PASS "$work_dir/guest-results.log"
        fi
        grep -xF RDMA_WRITE_INTERRUPT_PASS "$work_dir/guest-results.log"
        exit
    fi
    case "$pool_mode" in
        mutable) grep -xF MUTABLE_LEADER_FAILOVER_PASS "$work_dir/guest-results.log" ;;
        immutable) grep -xF IMMUTABLE_REQUIRED_REPLICA_PASS "$work_dir/guest-results.log" ;;
    esac
    exit 0
fi
{
    printf '#!/usr/bin/env bash\nset -euo pipefail\nexport OMNISTORE_NVME_POOL_MODE=%s\n' "$pool_mode"
    printf 'export OMNISTORE_NVME_TEST_NAME=%s\n' "$test_name"
    cat <<'GUEST'
bash /lab/with-cluster.sh bash -ec '
    export OMNISTORE_E2E_MONITORS=127.0.0.1:3333 OMNISTORE_E2E_DATA_TRANSPORT=rdma
    export OMNISTORE_GO_SDK_E2E=1 OMNISTORE_E2E_POOL_ID="$(cat /lab/pool-id)"
    export OMNISTORE_NATIVE_E2E_POOL_ID="$OMNISTORE_E2E_POOL_ID"
    export OMNISTORE_NATIVE_E2E_REFERENCES=/lab/native-refs.json OMNISTORE_E2E_REQUIRE_SPLIT=1
    /lab/bin/native-sdk-test -test.v -test.run "^$OMNISTORE_NVME_TEST_NAME$" -test.timeout 150s
    if [[ "$OMNISTORE_NVME_POOL_MODE" == immutable ]]; then
        /lab/bin/replica-contents-test -test.v -test.run "^TestLiveImmutableReplicaContents$" -test.timeout 45s
    fi
'
GUEST
} >"$work_dir/payload/guest.sh"
bash "$lab/run.sh" "$work_dir"
grep -E -- "^--- PASS: $test_name \\(" "$work_dir/guest-results.log"
if [[ "$pool_mode" == immutable ]]; then
    grep -E '^--- PASS: TestLiveImmutableReplicaContents \(' "$work_dir/guest-results.log"
fi
