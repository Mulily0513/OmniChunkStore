#!/usr/bin/env bash
# Copyright (c) 2026 OmniStore contributors.
# omnistore is licensed under Mulan PSL v2.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../.." && pwd)"

export OMNISTORE_TEST_SUITE=omnistore
export OMNISTORE_TEST_EXECUTE_SCRIPT="$script_dir/execute.sh"
"$repo_root/tests/lib/orchestrate.sh" "$@"
# The capacity scenario needs its own small devices. The preceding cluster's
# EXIT cleanup completes first; never keep two storage clusters running.
"$script_dir/sdk/go/capacity.sh"
exec bash "$script_dir/localstore/startup.sh"
