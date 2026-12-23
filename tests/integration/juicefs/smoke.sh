#!/usr/bin/env bash
set -euo pipefail

work=$(mktemp -d)
mount_dir="$work/mount"
juicefs="$work/juicefs"
fuse_meta=redis://juicefs-meta:6379/1
gateway_meta=redis://juicefs-meta:6379/2
monitors=omnistore-monitor-1:3333,omnistore-monitor-2:3333,omnistore-monitor-3:3333
gateway_url=http://127.0.0.1:9008
process_pid=

cleanup() {
    local rc=$?
    if mountpoint -q "$mount_dir"; then "$juicefs" umount "$mount_dir" || true; fi
    if [[ -n "$process_pid" ]]; then
        kill "$process_pid" 2>/dev/null || true
        wait "$process_pid" 2>/dev/null || true
    fi
    if (( rc != 0 )); then
        for log in "$work"/*.log; do
            [[ ! -f "$log" ]] || { echo "=== $log ==="; tail -100 "$log"; }
        done
    fi
    rm -rf "$work"
}
trap cleanup EXIT

wait_ready() {
    local description=$1
    shift
    for ((attempt = 0; attempt < 30; attempt++)); do
        if ! kill -0 "$process_pid" 2>/dev/null; then
            echo "[juicefs] $description process exited before readiness" >&2
            return 1
        fi
        if "$@"; then return 0; fi
        sleep 1
    done
    echo "[juicefs] $description did not become ready" >&2
    return 1
}

stop_process() {
    kill "$process_pid" 2>/dev/null || true
    wait "$process_pid" 2>/dev/null || true
    process_pid=
}

start_fuse() {
    "$juicefs" mount --no-usage-report --cache-size=0 "$fuse_meta" "$mount_dir" >"$work/fuse-$1.log" 2>&1 &
    process_pid=$!
    wait_ready FUSE mountpoint -q "$mount_dir"
    [[ "$(findmnt -rn -o FSTYPE --mountpoint "$mount_dir")" == fuse.juicefs ]]
}

gateway_ready() {
    curl -fsS --max-time 1 "$gateway_url/minio/health/ready" >/dev/null 2>&1
}

start_gateway() {
    "$juicefs" gateway --no-usage-report --multi-buckets --cache-size=0 \
        "$gateway_meta" 127.0.0.1:9008 >"$work/gateway-$1.log" 2>&1 &
    process_pid=$!
    wait_ready Gateway gateway_ready
}

test -c /dev/fuse
test "$(go list -mod=readonly -m -f '{{.Replace.Dir}}' omnistorage/sdk/go)" = /workspace/OmniChunkStore/sdk/go
export OMNISTORE_SDK_DATA_TRANSPORT=tcp
go build -mod=readonly -buildvcs=false -o "$juicefs" .
go version -m "$juicefs" | grep -A1 'omnistorage/sdk/go'
mkdir "$mount_dir"
dd if=/dev/urandom of="$work/payload" bs=1M count=9 status=none

echo '[juicefs] FUSE: format, mount, write and remount'
"$juicefs" format --storage omnistore --bucket "omnistore://fb?pool-id=1&mon=$monitors" "$fuse_meta" ci-fuse
"$juicefs" status "$fuse_meta" | jq -e '.Setting.Storage == "omnistore" and .Setting.MetaVersion == 2' >/dev/null
start_fuse write
mkdir "$mount_dir/files"
dd if="$work/payload" of="$mount_dir/files/staged" bs=1M conv=fsync status=none
mv "$mount_dir/files/staged" "$mount_dir/files/persisted"
touch "$mount_dir/files/empty"
"$juicefs" umount "$mount_dir"
stop_process
start_fuse read
test "$(ls -1 "$mount_dir/files")" = $'empty\npersisted'
test -f "$mount_dir/files/empty"
test ! -s "$mount_dir/files/empty"
cmp "$work/payload" "$mount_dir/files/persisted"
rm "$mount_dir/files/empty" "$mount_dir/files/persisted"
rmdir "$mount_dir/files"
test ! -e "$mount_dir/files"
"$juicefs" umount "$mount_dir"
stop_process
echo '[juicefs] FUSE passed'

echo '[juicefs] Gateway: format, put via S3 and restart'
export MINIO_ROOT_USER=ci-gateway MINIO_ROOT_PASSWORD=ci-gateway-password
export AWS_ACCESS_KEY_ID="$MINIO_ROOT_USER" AWS_SECRET_ACCESS_KEY="$MINIO_ROOT_PASSWORD"
export AWS_DEFAULT_REGION=us-east-1 AWS_EC2_METADATA_DISABLED=true
export AWS_REQUEST_CHECKSUM_CALCULATION=when_required AWS_RESPONSE_CHECKSUM_VALIDATION=when_required
aws=(aws --endpoint-url "$gateway_url")
bucket=ci-objects
key=dir/payload
"$juicefs" format --storage omnistore --bucket "omnistore://fb?pool-id=1&mon=$monitors" "$gateway_meta" ci-gateway
"$juicefs" status "$gateway_meta" | jq -e '.Setting.Storage == "omnistore" and .Setting.MetaVersion == 2' >/dev/null
start_gateway write
"${aws[@]}" s3api create-bucket --bucket "$bucket"
"${aws[@]}" s3 cp --only-show-errors "$work/payload" "s3://$bucket/$key"
stop_process
start_gateway read
test "$("${aws[@]}" s3api head-object --bucket "$bucket" --key "$key" --query ContentLength --output text)" -eq "$(stat -c %s "$work/payload")"
test "$("${aws[@]}" s3api list-objects-v2 --bucket "$bucket" --prefix dir/ --query 'Contents[].Key' --output text)" = "$key"
"${aws[@]}" s3 cp --only-show-errors "s3://$bucket/$key" "$work/download"
cmp "$work/payload" "$work/download"
"${aws[@]}" s3api get-object --bucket "$bucket" --key "$key" --range bytes=4194272-4194335 \\
    "$work/gateway-range" | jq -e '.ContentLength == 64 and .ContentRange == "bytes 4194272-4194335/9437184"' >/dev/null
dd if="$work/payload" of="$work/expected-range" bs=1 skip=4194272 count=64 status=none
cmp "$work/expected-range" "$work/gateway-range"
"${aws[@]}" s3api delete-object --bucket "$bucket" --key "$key"
test "$("${aws[@]}" s3api list-objects-v2 --bucket "$bucket" --prefix dir/ --query 'length(Contents || `[]`)' --output text)" -eq 0
"${aws[@]}" s3api delete-bucket --bucket "$bucket"
echo '[juicefs] Gateway passed'
