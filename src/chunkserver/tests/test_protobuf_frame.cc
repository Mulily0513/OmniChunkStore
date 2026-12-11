// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "transport/tcp/protobuf_frame.h"
#include "transport/rpc/rpc_controller.h"
#include "transport/generated/chunkserver.pb.h"
#include <google/protobuf/unknown_field_set.h>
#include <cstdio>
#include <cstdlib>
#include <thread>

namespace {
void require(bool value, const char* message) {
    if (!value) { std::fprintf(stderr, "%s\n", message); std::exit(1); }
}

void test_native_encoding(size_t size) {
    auto message = std::make_unique<osd::read_reply>();
    std::string payload(size, '\0');
    for (size_t i = 0; i < size; ++i) payload[i] = static_cast<char>(i * 29 + 7);
    message->set_state(-EILSEQ);
    message->set_data(payload);
    auto* unknown = message->GetReflection()->MutableUnknownFields(message.get());
    unknown->AddVarint(100, 123456789);
    unknown->AddFixed32(101, 0x12345678);
    unknown->AddFixed64(102, 0xabcdef0123456789ULL);
    unknown->AddLengthDelimited(103, std::string("unknown\0tail", 12));
    const auto expected = message->SerializeAsString();
    const auto* original_data = message->data().data();
    const auto header = msg::tcp::make_header(msg::tcp::rpc_flag_response, 42, 0, 0, expected.size());
    msg::tcp::protobuf_frame frame(header, std::move(message));
    require(frame.serialize(expected.size()), "native segmented serialization failed");
    std::string actual;
    bool aliased = false;
    for (const auto& buffer : frame.body_buffers()) {
        actual.append(static_cast<const char*>(buffer.iov_base), buffer.iov_len);
        aliased |= buffer.iov_base == original_data && buffer.iov_len == size;
    }
    require(actual == expected, "native bytes/unknown fields changed");
    if (size >= 256 * 1024)
        require(aliased && frame.aliased_bytes() >= size, "large payload was copied, not aliased");

    int sockets[2];
    require(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0, "socketpair failed");
    std::thread reader([&] {
        msg::tcp::rpc_frame_header received;
        std::string body(expected.size(), '\0');
        require(msg::tcp::read_full(sockets[1], &received, sizeof(received)), "frame header read failed");
        require(std::memcmp(&received, &header, sizeof(header)) == 0, "frame header changed");
        require(msg::tcp::read_full(sockets[1], body.data(), body.size()), "frame body read failed");
        require(body == expected, "sendmsg truncated/reordered native protobuf bytes");
    });
    require(frame.write(sockets[0]), "scatter/gather send failed");
    reader.join();
    ::close(sockets[1]);
    require(!frame.write(sockets[0]), "closed peer must fail without SIGPIPE");
    ::close(sockets[0]);
}

void test_partial_writes() {
    std::array<std::string, 12> strings;
    std::vector<iovec> buffers;
    std::string expected, actual;
    for (size_t i = 0; i < strings.size(); ++i) {
        strings[i] = std::to_string(i) + "abc";
        expected += strings[i];
        buffers.push_back({strings[i].data(), strings[i].size()});
        buffers.push_back({nullptr, 0});
    }
    unsigned calls = 0;
    require(msg::tcp::detail::write_buffers(buffers, 3, [&](const msghdr& message) -> ssize_t {
        require(message.msg_iovlen <= 3, "IOV_MAX submission bound ignored");
        if (++calls == 1) { errno = EINTR; return -1; }
        size_t written = 0;
        for (size_t i = 0; i < message.msg_iovlen && written < 2; ++i) {
            const auto count = std::min<size_t>(2 - written, message.msg_iov[i].iov_len);
            if (count) actual.append(static_cast<const char*>(message.msg_iov[i].iov_base), count);
            written += count;
        }
        return written;
    }), "partial/EINTR sends failed");
    require(actual == expected, "partial send lost/repeated/reordered bytes");
    require(!msg::tcp::detail::write_buffers(buffers, 3, [](const msghdr&) -> ssize_t {
        errno = EPIPE; return -1;
    }), "EPIPE ignored");
    require(!msg::tcp::detail::write_buffers(buffers, 3, [](const msghdr&) -> ssize_t { return 0; }),
            "zero progress must fail");
}

void test_poll_send_budget() {
    std::string prefix = "header";
    std::string payload(41, 'p');
    std::string suffix = "tail";
    std::vector<iovec> vectors{{prefix.data(), prefix.size()}, {payload.data(), payload.size()},
                               {suffix.data(), suffix.size()}};
    std::string wire;
    size_t first = 0;
    constexpr size_t budget = 8;
    auto send = [&](const msghdr& msg) -> ssize_t {
        size_t count = 0;
        for (size_t i = 0; i < msg.msg_iovlen; ++i) {
            const auto& entry = msg.msg_iov[i];
            count += entry.iov_len;
            wire.append(static_cast<const char*>(entry.iov_base), entry.iov_len);
        }
        require(count <= budget, "aliased payload exceeded poll byte budget");
        return count;
    };
    using msg::tcp::detail::send_result;
    auto blocked = msg::tcp::detail::send_buffers(vectors, first, 3, [](const msghdr&) -> ssize_t {
        errno = EAGAIN;
        return -1;
    }, budget);
    require(blocked == send_result::blocked && vectors[1].iov_len == payload.size(),
            "blocked send changed the aliased buffer");
    send_result result = send_result::progress;
    for (size_t i = 0; i < 8 && result == send_result::progress; ++i)
        result = msg::tcp::detail::send_buffers(vectors, first, 3, send, budget);
    require(result == send_result::done && wire == prefix + payload + suffix,
            "budgeted sends lost or reordered bytes");
}

void test_external_bytes(size_t size) {
    unsigned released = 0;
    auto storage = std::shared_ptr<char>(new char[size + 37], [&released](char* p) {
        ++released; delete[] p;
    });
    for (size_t i = 0; i < size + 37; ++i) storage.get()[i] = static_cast<char>(i * 29 + 7);
    auto message = std::make_unique<osd::read_reply>();
    message->set_state(-EILSEQ);
    message->GetReflection()->MutableUnknownFields(message.get())->AddVarint(100, 123456789);
    osd::read_reply expected = *message;
    expected.set_data(storage.get() + 37, size);
    msg::rpc_controller controller;
    require(!controller.attach_response_bytes(*message, osd::read_reply::kStateFieldNumber,
        std::shared_ptr<const char>(storage, storage.get() + 37), size), "non-bytes field accepted");
    require(!controller.attach_response_bytes(*message, 500,
        std::shared_ptr<const char>(storage, storage.get() + 37), size), "unknown field accepted");
    require(controller.attach_response_bytes(*message, osd::read_reply::kDataFieldNumber,
        std::shared_ptr<const char>(storage, storage.get() + 37), size), "external bytes rejected");
    msg::rpc_controller peer;
    osd::write_request request;
    require(peer.attach_payload(msg::rpc_controller::direction::request, request,
        {osd::write_request::kDataFieldNumber, std::shared_ptr<const char>(storage, storage.get() + 37), size}),
        "same immutable storage rejected by a second RPC");
    require(!controller.attach_response_bytes(*message, osd::read_reply::kDataFieldNumber,
        std::shared_ptr<const char>(storage, storage.get() + 37), size), "second bytes field accepted");
    const char* pointer = storage.get() + 37;
    auto bytes = controller.take_response_bytes();
    const auto encoded_size = message->ByteSizeLong() + bytes->encoded_size();
    require(encoded_size == expected.ByteSizeLong(), "native length/tag sizing changed");
    auto frame = std::make_unique<msg::tcp::protobuf_frame>(
        msg::tcp::make_header(msg::tcp::rpc_flag_response, 42, 0, 0, encoded_size),
        std::move(message), std::move(bytes));
    bytes.reset(); storage.reset(); controller.Reset();
    require(released == 0, "buffer released before serialization");
    require(frame->serialize(encoded_size), "external native serialization failed");
    std::string encoded;
    bool aliased = false;
    for (const auto& buffer : frame->body_buffers()) {
        encoded.append(static_cast<const char*>(buffer.iov_base), buffer.iov_len);
        aliased |= buffer.iov_base == pointer && buffer.iov_len == size;
    }
    osd::read_reply actual;
    require(actual.ParseFromString(encoded) && actual.SerializeAsString() == expected.SerializeAsString(),
        "external bytes changed protobuf fields/unknown fields/range");
    if (size >= 4096) require(aliased && frame->aliased_bytes() >= size, "external payload copied");
    require(released == 0, "buffer released before queued send/drop");
    frame.reset();
    require(released == 0, "first RPC released storage still owned by the second RPC");
    peer.Reset();
    require(released == 1, "buffer leaked or released twice after dropped frame");

    message = std::make_unique<osd::read_reply>();
    message->set_data("already-set");
    auto existing = std::make_shared<const std::string>("other");
    require(!controller.attach_response_bytes(*message, osd::read_reply::kDataFieldNumber,
        std::shared_ptr<const char>(existing, existing->data()), existing->size()),
        "existing field overwritten by attachment");
    require(!controller.attach_response_bytes(*message, osd::read_reply::kDataFieldNumber, {}, 1),
        "null attachment accepted");
}
} // namespace

int main() {
    ::alarm(30);
    for (size_t size : {0u, 1u, 127u, 128u, 4095u, 4096u, 256u * 1024, 4u * 1024 * 1024})
        test_native_encoding(size);
    test_partial_writes();
    test_poll_send_budget();
    for (size_t size : {1u, 127u, 128u, 4095u, 4096u, 64u * 1024, 4u * 1024 * 1024})
        test_external_bytes(size);
    ::alarm(0);
    std::puts("Native Protobuf aliasing/wire/unknown-fields/partial-send regression passed");
}
