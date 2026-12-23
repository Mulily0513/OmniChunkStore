#!/usr/bin/env bash
set -euo pipefail

juicefs=$1
redis_host=$2
redis_port=$3
endpoint=$4
meta_url="redis://$redis_host:$redis_port/3"
redis=(redis-cli --raw -h "$redis_host" -p "$redis_port" -n 3)
work=$(mktemp -d)
mount_dir="$work/mount"
mount_pid=
cleanup() {
    local rc=$?
    if mountpoint -q "$mount_dir"; then "$juicefs" umount "$mount_dir" || true; fi
    if [[ -n "$mount_pid" ]]; then kill "$mount_pid" 2>/dev/null || true; wait "$mount_pid" 2>/dev/null || true; fi
    if (( rc != 0 )) && [[ -f "$work/mount.log" ]]; then tail -100 "$work/mount.log"; fi
    rm -rf "$work"
}
trap cleanup EXIT

test "$("${redis[@]}" dbsize)" -eq 0
"$juicefs" format --storage omnistore --bucket "$endpoint" --trash-days 0 "$meta_url" ci-physical-gc
mkdir "$mount_dir"
"$juicefs" mount --no-usage-report --cache-size=0 --max-deletes=0 "$meta_url" "$mount_dir" >"$work/mount.log" 2>&1 &
mount_pid=$!
for attempt in {1..30}; do
    if mountpoint -q "$mount_dir"; then break; fi
    kill -0 "$mount_pid"
    sleep 1
done
test "$(findmnt -rn -o FSTYPE --mountpoint "$mount_dir")" = fuse.juicefs
printf '%s\n' 'Omni metadata-directed GC fixture' >"$work/payload"
dd if="$work/payload" of="$mount_dir/live" conv=fsync status=none
dd if="$work/payload" of="$mount_dir/removable" conv=fsync status=none
before=$("${redis[@]}" --scan --pattern 'omni:blocks:*' | sort)
test "$(wc -l <<<"$before")" -eq 2
rm "$mount_dir/removable"
"$juicefs" gc "$meta_url"
test "$("${redis[@]}" --scan --pattern 'omni:blocks:*' | sort)" = "$before"
"$juicefs" gc --delete "$meta_url"
after=$("${redis[@]}" --scan --pattern 'omni:blocks:*' | sort)
test -n "$after"
test "$(wc -l <<<"$after")" -eq 1
grep -Fxq "$after" <<<"$before"
cmp "$work/payload" "$mount_dir/live"
"$juicefs" gc --delete "$meta_url"
test "$("${redis[@]}" --scan --pattern 'omni:blocks:*' | sort)" = "$after"
echo '[juicefs] Omni physical GC passed'
