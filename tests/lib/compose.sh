#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.

# Compose setup shared by every integration and performance suite.  The
# scenario entrypoint supplies the overlay list; this file turns that list
# into one Compose project and exports it to the test callback.

setup_compose() {
    compose=(
        docker compose
        -p "$project_name"
        -f "$base_compose_file"
        -f "$cache_compose_file"
        -f "$test_cluster_compose_file"
    )
    compose_files=(
        "$base_compose_file"
        "$cache_compose_file"
        "$test_cluster_compose_file"
    )

    if [[ -n "$compose_overlays" ]]; then
        IFS=':' read -r -a overlay_files <<< "$compose_overlays"
        for overlay_file in "${overlay_files[@]}"; do
            [[ -n "$overlay_file" ]] || continue
            compose+=( -f "$overlay_file" )
            compose_files+=("$overlay_file")
        done
    else
        overlay_files=()
    fi

    compose_with_profile=("${compose[@]}")
    if [[ -n "$compose_profile" ]]; then
        compose_with_profile+=(--profile "$compose_profile")
    fi

    export OMNISTORE_COMPOSE_PROJECT="$project_name"
    export OMNISTORE_COMPOSE_FILE="$base_compose_file"
    compose_extra_files=("${compose_files[@]:1}")
    export OMNISTORE_COMPOSE_EXTRA_FILES="${compose_extra_files[*]}"
    export OMNISTORE_TEST_COMPOSE_FILES="${compose_files[*]}"

    if [[ -n "${OMNISTORE_TEST_REQUIRED_SERVICES:-}" ]]; then
        read -r -a cluster_services <<< "$OMNISTORE_TEST_REQUIRED_SERVICES"
    else
        cluster_services=(
            omnistore-monitor-1
            omnistore-monitor-2
            omnistore-monitor-3
        )
        if [[ -n "$cluster_extra_services" ]]; then
            read -r -a extra_services <<< "$cluster_extra_services"
            cluster_services+=("${extra_services[@]}")
        fi
    fi
}

validate_compose_files() {
    [[ -f "$base_compose_file" ]] || {
        echo "[test] missing $base_compose_file" >&2
        return 1
    }
    [[ -f "$cache_compose_file" ]] || {
        echo "[test] missing $cache_compose_file" >&2
        return 1
    }
    [[ -f "$test_cluster_compose_file" ]] || {
        echo "[test] missing $test_cluster_compose_file" >&2
        return 1
    }
    if [[ -n "$compose_overlays" ]]; then
        for overlay_file in "${overlay_files[@]}"; do
            [[ -z "$overlay_file" || -f "$overlay_file" ]] || {
                echo "[test] missing $overlay_file" >&2
                return 1
            }
        done
    fi
}

ensure_cache_volumes() {
    cache_volumes=(
        "${OMNISTORE_TEST_DEPS_VOLUME:-omnistorage_omnistore-deps}"
        "${OMNISTORE_TEST_GO_BUILD_CACHE_VOLUME:-omnistorage_go-build-cache}"
        "${OMNISTORE_TEST_GO_MOD_CACHE_VOLUME:-omnistorage_go-mod-cache}"
    )
    if [[ -n "${OMNISTORE_TEST_CACHE_VOLUMES:-}" ]]; then
        read -r -a extra_cache_volumes <<< "$OMNISTORE_TEST_CACHE_VOLUMES"
        cache_volumes+=("${extra_cache_volumes[@]}")
    fi

    for cache_volume in "${cache_volumes[@]}"; do
        if ! docker volume inspect "$cache_volume" >/dev/null 2>&1; then
            echo "[test] creating shared cache volume: $cache_volume"
            docker volume create "$cache_volume" >/dev/null
        fi
    done
}

test_image_is_current() {
    local image_created image_epoch dockerfile_epoch

    [[ -n "$test_image" && -f "$test_dockerfile" ]] || return 1
    image_created="$(docker image inspect "$test_image" --format '{{.Created}}' 2>/dev/null || true)"
    [[ -n "$image_created" ]] || return 1

    # Compare the image creation time with the Dockerfile mtime.  Support both
    # macOS (the primary Docker Desktop development host) and Linux CI hosts.
    image_created="${image_created%%.*}"
    image_created="${image_created%Z}"
    if date -j -u -f '%Y-%m-%dT%H:%M:%S' "$image_created" '+%s' >/dev/null 2>&1; then
        image_epoch="$(date -j -u -f '%Y-%m-%dT%H:%M:%S' "$image_created" '+%s')"
    else
        image_epoch="$(date -u -d "$image_created" '+%s' 2>/dev/null || true)"
    fi
    dockerfile_epoch="$(stat -c %Y "$test_dockerfile" 2>/dev/null || stat -f %m "$test_dockerfile")"
    [[ "$image_epoch" =~ ^[0-9]+$ && "$dockerfile_epoch" =~ ^[0-9]+$ ]] || return 1
    (( image_epoch >= dockerfile_epoch ))
}
