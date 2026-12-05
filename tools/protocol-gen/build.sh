#!/bin/bash
set -euo pipefail

echo "try to build proto files"

buildtype="cpp"
usage() {
    echo "Usage: $0 [options]"
    echo "Options:"
    echo "  -t, --buildtype : can be golang or cpp"
    exit 1
}

if [ "$#" -eq 0 ] || [ "$1" = "--help" ]; then
    usage
fi

while [ "$#" -gt 0 ]; do
    case "$1" in
        -t|--buildtype)
            shift
            buildtype="$1"
            ;;
        *)
            echo "Unknown argument: $1"
            usage
            ;;
    esac
    shift
done

if [ "$buildtype" != "cpp" ] && [ "$buildtype" != "golang" ]; then
    echo "buildtype only can be golang or cpp"
    exit 1
fi

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../.." && pwd)"
data_proto_dir="$repo_root/src/chunkserver/transport/protocol"
monitor_proto_dir="$repo_root/api/proto/monitor"
chunkserver_proto_dir="$repo_root/api/proto/chunkserver"

cpp_source_dir="$repo_root/src/chunkserver/transport/generated"
cpp_include_dir="$cpp_source_dir"
monitor_go_include_dir="$repo_root/src/monitor/transport/protocol/generated"
sdk_go_monitor_dir="$repo_root/sdk/go/internal/protocol/monitorpb"
sdk_go_data_dir="$repo_root/sdk/go/internal/protocol/chunkserverpb"

mkdir -p "$cpp_include_dir" "$monitor_go_include_dir" \
    "$sdk_go_monitor_dir" "$sdk_go_data_dir"

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

generate_cpp_proto() {
    local proto_dir="$1"
    local proto_file="$2"
    local output_header="$3"
    local output_source="$4"
    local generated_include="$5"
    local imports_node="${6:-false}"
    local imports_data="${7:-false}"
    local generated_base="${8:-${proto_file%.proto}}"
    local proto_base="${proto_file%.proto}"

    rm -f "$tmp_dir"/*.pb.h "$tmp_dir"/*.pb.cc
    (cd "$proto_dir" && protoc \
        --proto_path="$proto_dir" \
        --proto_path="$monitor_proto_dir" \
        --proto_path="$chunkserver_proto_dir" \
        --cpp_out="$tmp_dir" "$proto_file")

    if [ -n "$generated_include" ]; then
        sed -i "s|#include \"${proto_base}.pb.h\"|#include \"${generated_include}/${generated_base}.pb.h\"|" \
            "$tmp_dir/${proto_base}.pb.cc"
    fi
    if [ "$imports_node" = "true" ]; then
        sed -i 's|#include "node_msg.pb.h"|#include "transport/generated/node_msg.pb.h"|' \
            "$tmp_dir/${proto_base}.pb.h"
    fi
    if [ "$imports_data" = "true" ]; then
        sed -i 's|#include "chunkserver.pb.h"|#include "transport/generated/chunkserver.pb.h"|' \
            "$tmp_dir/${proto_base}.pb.h"
    fi

    if ! cmp -s "$output_header" "$tmp_dir/${proto_base}.pb.h" || \
       ! cmp -s "$output_source" "$tmp_dir/${proto_base}.pb.cc"; then
        install -m 0644 "$tmp_dir/${proto_base}.pb.h" "$output_header"
        install -m 0644 "$tmp_dir/${proto_base}.pb.cc" "$output_source"
    fi
}

generate_cpp_grpc_proto() {
    local proto_dir="$1"
    local proto_file="$2"
    local output_header="$3"
    local output_source="$4"
    local generated_include="$5"
    local generated_base="${6:-${proto_file%.proto}}"

    rm -f "$tmp_dir"/*.grpc.pb.h "$tmp_dir"/*.grpc.pb.cc
    (cd "$proto_dir" && protoc --grpc_out="$tmp_dir" \
        --plugin="protoc-gen-grpc=$(command -v grpc_cpp_plugin)" "$proto_file")

    sed -i "s|^#include \"${proto_file%.proto}.pb.h\"$|#include \"${generated_include}/${generated_base}.pb.h\"|" \
        "$tmp_dir/${proto_file%.proto}.grpc.pb.h"
    sed -i "s|^#include \"${proto_file%.proto}.pb.h\"$|#include \"${generated_include}/${generated_base}.pb.h\"|" \
        "$tmp_dir/${proto_file%.proto}.grpc.pb.cc"
    sed -i "s|^#include \"${proto_file%.proto}.grpc.pb.h\"$|#include \"${generated_include}/${generated_base}.grpc.pb.h\"|" \
        "$tmp_dir/${proto_file%.proto}.grpc.pb.cc"
    if ! cmp -s "$output_header" "$tmp_dir/${proto_file%.proto}.grpc.pb.h" || \
       ! cmp -s "$output_source" "$tmp_dir/${proto_file%.proto}.grpc.pb.cc"; then
        install -m 0644 "$tmp_dir/${proto_file%.proto}.grpc.pb.h" "$output_header"
        install -m 0644 "$tmp_dir/${proto_file%.proto}.grpc.pb.cc" "$output_source"
    fi
}

if [ "$buildtype" = "cpp" ]; then
    generate_cpp_proto "$data_proto_dir" node_msg.proto \
        "$cpp_include_dir/node_msg.pb.h" "$cpp_source_dir/node_msg.pb.cc" \
        transport/generated
    generate_cpp_proto "$data_proto_dir" raft_msg.proto \
        "$cpp_include_dir/raft_msg.pb.h" "$cpp_source_dir/raft_msg.pb.cc" \
        transport/generated true
    generate_cpp_proto "$chunkserver_proto_dir" chunkserver.proto \
        "$cpp_include_dir/chunkserver.pb.h" "$cpp_source_dir/chunkserver.pb.cc" \
        transport/generated false false chunkserver
    generate_cpp_proto "$data_proto_dir" internal_osd.proto \
        "$cpp_include_dir/internal_osd.pb.h" "$cpp_source_dir/internal_osd.pb.cc" \
        transport/generated true true
    generate_cpp_proto "$monitor_proto_dir" monitor.proto \
        "$cpp_include_dir/monitor.pb.h" "$cpp_source_dir/monitor.pb.cc" \
        transport/generated false false monitor
    generate_cpp_grpc_proto "$monitor_proto_dir" monitor.proto \
        "$cpp_include_dir/monitor.grpc.pb.h" "$cpp_source_dir/monitor.grpc.pb.cc" \
        transport/generated monitor
else
    generate_go_proto() {
        local proto_dir="$1"
        local proto_file="$2"
        local output_dir="$3"
        local output_file="${4:-${proto_file%.proto}.pb.go}"
        local generator="${5:-gogo}"
        local generated_file="${proto_file%.proto}.pb.go"
        local plugin_args=()
        if [ "$generator" = gogofast ]; then
            local plugin
            plugin="$(command -v protoc-gen-gogofast || true)"
            if [ -z "$plugin" ]; then
                plugin="$tmp_dir/protoc-gen-gogofast"
                # Build from the SDK's pinned module dependency, not @latest.
                (cd "$repo_root/sdk/go" && go build -o "$plugin" \
                    github.com/gogo/protobuf/protoc-gen-gogofast)
            fi
            plugin_args=("--plugin=protoc-gen-gogofast=$plugin")
        fi
        rm -f "$tmp_dir/$generated_file"
        (cd "$proto_dir" && protoc "${plugin_args[@]}" \
            "--${generator}_out=plugins=grpc:$tmp_dir" "$proto_file")
        install -m 0644 "$tmp_dir/$generated_file" "$output_dir/$output_file"
    }

    generate_go_proto "$monitor_proto_dir" monitor.proto "$monitor_go_include_dir" messages.pb.go
    generate_go_proto "$monitor_proto_dir" monitor.proto "$sdk_go_monitor_dir" messages.pb.go
    # Keep the wire schema and unknown fields; generate the data-plane codecs
    # with the existing gogo project instead of its allocating reflection path.
    generate_go_proto "$chunkserver_proto_dir" chunkserver.proto "$sdk_go_data_dir" chunkserver.pb.go gogofast
fi
