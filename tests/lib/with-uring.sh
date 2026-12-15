#!/usr/bin/env bash
set -euo pipefail

seccomp_dir=$(mktemp -d)
trap 'rm -rf "$seccomp_dir"' EXIT
profile_commit=9ee3204f0d0cfa19ca2c6a7b0fcf5a2b353954ae
profile_sha=3320527d4568265ac97a077609b1bfd4cfd0d789eeb9239b7e094b1526675406
curl -fsSL --max-time 30 "https://raw.githubusercontent.com/moby/profiles/$profile_commit/seccomp/default.json" >"$seccomp_dir/default.json"
printf '%s  %s\n' "$profile_sha" "$seccomp_dir/default.json" | shasum -a 256 -c -
export OMNISTORE_TEST_URING_SECCOMP="$seccomp_dir/uring.json"
jq '.syscalls += [{names: ["io_uring_setup", "io_uring_enter", "io_uring_register"], action: "SCMP_ACT_ALLOW"}]' \
    "$seccomp_dir/default.json" >"$OMNISTORE_TEST_URING_SECCOMP"
"$@"
