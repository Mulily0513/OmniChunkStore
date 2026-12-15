#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# OmniChunkStore is licensed under Mulan PSL v2.

# The JuiceFS source checkout is kept next to OmniChunkStore because the
# Docker Compose files mount their common parent as /workspace.

juicefs_project_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
juicefs_checkout="$juicefs_project_root/../juicefs"
juicefs_repository="${JUICEFS_REPOSITORY:-https://github.com/Mulily0513/juicefs.git}"
juicefs_ref="${JUICEFS_REF:-omnistore-integration}"
juicefs_commit="${JUICEFS_COMMIT:-}"

normalize_git_url() {
    printf '%s\n' "$1" \
        | sed -E 's#^git@([^:]+):#https://\1/#; s#\.git$##; s#/$##' \
        | tr '[:upper:]' '[:lower:]'
}

prepare_juicefs_checkout() {
    if [[ ! -e "$juicefs_checkout" ]]; then
        if [[ -n "$juicefs_commit" ]]; then
            echo "[juicefs] fetching $juicefs_repository ($juicefs_commit)"
            git init -q "$juicefs_checkout"
            git -C "$juicefs_checkout" remote add origin "$juicefs_repository"
            git -C "$juicefs_checkout" fetch --depth 1 origin "$juicefs_commit"
            git -C "$juicefs_checkout" switch --detach FETCH_HEAD
        else
            echo "[juicefs] cloning $juicefs_repository ($juicefs_ref)"
            git clone --depth 1 --branch "$juicefs_ref" "$juicefs_repository" "$juicefs_checkout"
        fi
    fi

    git -C "$juicefs_checkout" rev-parse --is-inside-work-tree >/dev/null 2>&1 || {
        echo "[juicefs] expected a Git checkout at $juicefs_checkout" >&2
        echo "[juicefs] remove or rename the directory, then rerun the command" >&2
        return 1
    }

    local actual_repository actual_ref commit
    actual_repository="$(git -C "$juicefs_checkout" remote get-url origin 2>/dev/null || true)"
    if [[ "$(normalize_git_url "$actual_repository")" != "$(normalize_git_url "$juicefs_repository")" ]]; then
        echo "[juicefs] checkout remote does not match the configured fork" >&2
        echo "[juicefs] expected: $juicefs_repository" >&2
        echo "[juicefs] actual:   ${actual_repository:-<missing origin>}" >&2
        return 1
    fi

    if [[ -n "$juicefs_commit" ]]; then
        commit="$(git -C "$juicefs_checkout" rev-parse HEAD)"
        if [[ "$commit" != "$juicefs_commit" ]] || ! git -C "$juicefs_checkout" diff --quiet HEAD --; then
            echo "[juicefs] expected an unmodified checkout of $juicefs_commit; current HEAD is $commit" >&2
            return 1
        fi
        echo "[juicefs] using $juicefs_repository@$commit"
        return 0
    fi

    actual_ref="$(git -C "$juicefs_checkout" symbolic-ref --quiet --short HEAD || true)"
    if [[ "$actual_ref" != "$juicefs_ref" ]]; then
        echo "[juicefs] checkout must use branch '$juicefs_ref'" >&2
        echo "[juicefs] actual branch: ${actual_ref:-<detached HEAD>}" >&2
        echo "[juicefs] switch it explicitly, then rerun the command" >&2
        return 1
    fi

    commit="$(git -C "$juicefs_checkout" rev-parse --short HEAD)"
    echo "[juicefs] using $juicefs_repository#$juicefs_ref ($commit)"
}
