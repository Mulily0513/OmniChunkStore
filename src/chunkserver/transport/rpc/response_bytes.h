// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include <google/protobuf/message.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/wire_format_lite.h>
#include <memory>

namespace msg {
// A singular bytes field whose immutable storage is retained through sending.
// Protobuf still owns tag/length encoding and all other message fields.
struct response_bytes {
    int field_number;
    std::shared_ptr<const char> data;
    size_t size;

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
