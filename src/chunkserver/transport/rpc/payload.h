// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include <google/protobuf/message.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/wire_format_lite.h>
#include <memory>
#include <optional>
#include <utility>

#include "runtime/memory/dma_buffer.h"

namespace msg {
// A singular bytes field whose immutable storage is retained through sending.
// Protobuf still owns tag/length encoding and all other message fields.
struct rpc_payload {
    int field_number;
    std::shared_ptr<const char> data;
    size_t size;
    std::shared_ptr<const runtime::memory::dma_buffer> dma_owner{};
    size_t dma_offset{};

    static std::optional<rpc_payload> from_dma(int field_number,
                                               runtime::memory::dma_buffer buffer,
                                               size_t offset, size_t size) {
        if (!buffer || !size || !buffer.view(offset, size)) return std::nullopt;
        auto owner = std::make_shared<const runtime::memory::dma_buffer>(std::move(buffer));
        auto bytes = std::shared_ptr<const char>(owner, owner->data() + offset);
        return rpc_payload{field_number, std::move(bytes), size, std::move(owner), offset};
    }

    void write_prefix(google::protobuf::io::CodedOutputStream& output) const {
        using wire = google::protobuf::internal::WireFormatLite;
        wire::WriteTag(field_number, wire::WIRETYPE_LENGTH_DELIMITED, &output);
        output.WriteVarint32(static_cast<uint32_t>(size));
    }

    void write_to(google::protobuf::io::CodedOutputStream& output) const {
        write_prefix(output);
        output.WriteRawMaybeAliased(data.get(), static_cast<int>(size));
    }

    void materialize(google::protobuf::Message& message) const {
        const auto* field = message.GetDescriptor()->FindFieldByNumber(field_number);
        message.GetReflection()->SetString(&message, field, std::string(data.get(), size));
    }

    size_t encoded_size() const {
        using wire = google::protobuf::internal::WireFormatLite;
        return wire::TagSize(field_number, wire::TYPE_BYTES) + wire::LengthDelimitedSize(size);
    }
};
} // namespace msg
