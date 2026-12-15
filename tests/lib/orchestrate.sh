#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.
set -Eeuo pipefail

# This is the shared test orchestrator.  A concrete suite entrypoint supplies
# the scenario-specific environment, then calls this script to build and
# prepare a temporary OmniStore cluster before invoking its execute.sh script.

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [[ -z "${OMNISTORE_TEST_URING_SECCOMP:-}" && -z "${OMNISTORE_TEST_CLUSTER_SETUP_SCRIPT:-}" ]]; then
    exec bash "$script_dir/with-uring.sh" bash "${BASH_SOURCE[0]}" "$@"
fi
repo_root="$(cd "$script_dir/../.." && pwd)"
suite="${OMNISTORE_TEST_SUITE:-omnistore}"
execute_script="${OMNISTORE_TEST_EXECUTE_SCRIPT:?OMNISTORE_TEST_EXECUTE_SCRIPT is required}"
project_prefix="${OMNISTORE_COMPOSE_PROJECT:-omnistorage}"
base_compose_file="${OMNISTORE_COMPOSE_FILE:-$repo_root/deploy/docker/compose/runtime.yml}"
test_cluster_compose_file="${OMNISTORE_TEST_CLUSTER_COMPOSE_FILE:-$repo_root/tests/infrastructure/common/compose/omnistore-test-cluster.yml}"
cache_compose_file="${OMNISTORE_BUILD_CACHE_COMPOSE_FILE:-$repo_root/tests/infrastructure/common/compose/build-cache.yml}"
compose_overlays="${OMNISTORE_TEST_COMPOSE_OVERLAYS:-}"
compose_profile="${OMNISTORE_TEST_COMPOSE_PROFILE:-}"
cluster_extra_services="${OMNISTORE_TEST_CLUSTER_SERVICES:-}"
start_extra_services="${OMNISTORE_TEST_START_SERVICES:-}"
build_services="${OMNISTORE_TEST_BUILD_SERVICES:-}"
test_image="${OMNISTORE_TEST_IMAGE:-}"
test_dockerfile="${OMNISTORE_TEST_DOCKERFILE:-}"
metadata_service="${OMNISTORE_TEST_METADATA_SERVICE:-}"
cluster_setup_script="${OMNISTORE_TEST_CLUSTER_SETUP_SCRIPT:-}"
cluster_setup_function="${OMNISTORE_TEST_CLUSTER_SETUP_FUNCTION:-start_test_cluster}"
build_base_service="${OMNISTORE_TEST_BUILD_BASE_SERVICE-omnistore-build}"
results_root="${OMNISTORE_TEST_RESULTS_DIR:-$repo_root/tests/results}"
run_id="$(date +%Y%m%d-%H%M%S)-$$"
result_dir="$results_root/$run_id"
project_name="${project_prefix}-${suite}-${run_id}"
metrics_sampler_pid=""

# Give each fresh OSD enough logical capacity for the selected test suite. The
# file remains sparse until SPDK writes to it and is removed with the temporary
# Compose volumes.
export OMNISTORE_OSD_DISK_SIZE="${OMNISTORE_TEST_OSD_DISK_SIZE:-${OMNISTORE_OSD_DISK_SIZE:-4G}}"

mkdir -p "$result_dir"
export OMNISTORE_TEST_RESULT_DIR="$result_dir"
exec > >(tee "$result_dir/test.log") 2>&1

source "$script_dir/compose.sh"
source "$script_dir/diagnostics.sh"
source "$script_dir/readiness.sh"
source "$script_dir/cluster-control.sh"
source "$script_dir/cluster.sh"
if [[ -n "$cluster_setup_script" ]]; then
    # Alternate backends can provide only their cluster lifecycle while
    # reusing the common Compose, logging, diagnostics, and cleanup helpers.
    source "$cluster_setup_script"
fi

check_command docker
check_disk_space
check_background_omnistore
setup_compose
validate_compose_files
ensure_cache_volumes

build_services_array=()
if [[ -n "$build_services" ]]; then
    read -r -a build_services_array <<< "$build_services"
fi

finish_test_run() {
    # Capture the suite status before cleanup helpers can overwrite `$?`.
    # Keeping this in a function makes the EXIT trap preserve failures from
    # image builds, cluster setup, and the test callback.
    local test_rc=$?
    stop_runtime_metrics_sampler
    collect_cluster_diagnostics "$test_rc"
}

trap finish_test_run EXIT

build_images="${OMNISTORE_TEST_BUILD_IMAGES:-auto}"
if (( ${#build_services_array[@]} > 0 )); then
    if [[ "$build_images" == "auto" ]]; then
        image_is_current=false
        test_image_is_current && image_is_current=true
        if [[ "$image_is_current" == true ]]; then
            build_images=0
        else
            echo "[test] test images are missing or stale; rebuilding"
            build_images=1
        fi
    fi
    if [[ "$build_images" == "1" ]]; then
        build_command=("${compose_with_profile[@]}" build)
        if [[ -n "$build_base_service" ]]; then
            build_command+=("$build_base_service")
        fi
        build_command+=("${build_services_array[@]}")
        if ! run_logged build-images "${build_command[@]}"; then
            echo "[test] build-images failed" >&2
            exit 1
        fi
    fi
fi

build_omnistore="${OMNISTORE_TEST_BUILD:-auto}"
if [[ "${OMNISTORE_TEST_BUILD_OMNISTORE:-1}" == "0" ]]; then
    build_omnistore=0
fi
if [[ "$build_omnistore" == "auto" ]]; then
    if [[ -x "$repo_root/build/bin/chunkserver" ]] &&
        [[ -x "$repo_root/build/bin/omnistorectl" ]]; then
        build_omnistore=0
    else
        build_omnistore=1
    fi
fi

if [[ "$build_omnistore" == "1" ]]; then
    if ! run_logged build-omnistore "${compose[@]}" run --rm --no-deps omnistore-build; then
        echo "[test] build-omnistore failed" >&2
        exit 1
    fi
fi

"$cluster_setup_function"
start_runtime_metrics_sampler
set +e
run_logged test-suite "$execute_script"
test_suite_rc=$?
set -e
stop_runtime_metrics_sampler
if (( test_suite_rc != 0 )); then
    exit "$test_suite_rc"
fi
