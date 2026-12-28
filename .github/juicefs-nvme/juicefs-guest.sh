#!/usr/bin/env bash
set -euo pipefail

export DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=l
apt=(apt-get -o Acquire::ForceIPv4=true -o Acquire::Retries=2 -o Acquire::https::Timeout=25 -o Acquire::Languages=none -o Dpkg::Use-Pty=0)
"${apt[@]}" install -y --no-install-recommends redis-server fuse3
modprobe fuse
test -c /dev/fuse
cd /lab
export LD_LIBRARY_PATH=/lab/lib
export PATH="/lab/aws-cli-v2:$PATH"
aws --version
for binary in bin/juicefs; do
    dependencies=$(ldd "$binary" 2>&1) || [[ "$dependencies" == *'not a dynamic executable'* ]]
    if [[ "$dependencies" == *'not found'* ]]; then echo "$dependencies"; exit 1; fi
done
bin/juicefs version

redis-server --bind 127.0.0.1 --port 16379 --save '' --appendonly no --daemonize yes
test "$(redis-cli -p 16379 ping)" = PONG
timeout 180 bash /lab/juicefs-smoke.sh
