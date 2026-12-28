#!/usr/bin/env bash
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
repo=$(dirname "$here")
mode=${1:-}
if [[ $(protoc --version) != 'libprotoc 3.12.4' ]]; then
  echo 'Protocol generation requires protoc 3.12.4' >&2
  exit 1
fi

case "$mode" in
  cpp)
    output=${2:?Specify the C++ output directory}
    mkdir -p "$output"
    output=$(cd "$output" && pwd)
    cd "$here"
    protoc --cpp_out="$output" ./*.proto
    protoc --grpc_out="$output" --plugin="protoc-gen-grpc=$(command -v grpc_cpp_plugin)" monitor.proto
    ;;
  go|check-go)
    export GOTOOLCHAIN=go1.25.10
    if [[ $(go env GOVERSION) != go1.25.10 ]]; then
      echo 'Go protocol generation requires the Go 1.25.10 toolchain' >&2
      exit 1
    fi
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    (
      cd "$repo/sdk/go"
      go build -mod=readonly -o "$tmp/" github.com/gogo/protobuf/protoc-gen-gogo github.com/gogo/protobuf/protoc-gen-gogofast
    )
    export PATH="$tmp:$PATH"
    cd "$here"
    protoc --gogo_out="plugins=grpc:$tmp" monitor.proto
    protoc --gogofast_out="plugins=grpc:$tmp" chunkserver.proto

    write_or_check() {
      local generated=$1 directory=$2 filename=$3
      if [[ "$mode" == go ]]; then
        install -d "$directory"
        install -m 0644 "$tmp/$generated" "$directory/$filename"
      else
        diff -u "$directory/$filename" "$tmp/$generated"
        local files
        files=$(find "$directory" -type f -name '*.pb.go' -printf '%P\n')
        if [[ "$files" != "$filename" ]]; then
          echo "Unexpected Go protocol files in $directory" >&2
          exit 1
        fi
      fi
    }
    write_or_check monitor.pb.go "$repo/src/monitor/transport/protocol/generated" messages.pb.go
    write_or_check monitor.pb.go "$repo/sdk/go/internal/protocol/monitorpb" messages.pb.go
    write_or_check chunkserver.pb.go "$repo/sdk/go/internal/protocol/chunkserverpb" chunkserver.pb.go
    ;;
  *)
    echo "Usage: $0 {cpp OUTPUT_DIR|go|check-go}" >&2
    exit 2
    ;;
esac
