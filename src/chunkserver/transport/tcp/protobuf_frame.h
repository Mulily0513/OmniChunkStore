// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include "transport/tcp/protocol.h"
#include "transport/rpc/response_bytes.h"
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream.h>
#include <google/protobuf/message.h>
#include <sys/uio.h>
#include <algorithm>
#include <array>
#include <cassert>
#include <deque>
#include <limits>
#include <memory>
#include <vector>

namespace msg::tcp {
namespace detail {
// The native Protobuf encoder owns field/tag/unknown-field handling. This sink
// only retains its small output buffers and borrowed, immutable bytes fields.
class segmented_output final : public google::protobuf::io::ZeroCopyOutputStream {
public:
    bool Next(void** data, int* size) override {
        auto& block = _blocks.emplace_back();
        *data = block.data();
        *size = static_cast<int>(block.size());
        _buffers.push_back({block.data(), block.size()});
        _bytes += block.size();
        return true;
    }
    void BackUp(int count) override {
        assert(count >= 0 && !_buffers.empty() && static_cast<size_t>(count) <= _buffers.back().iov_len);
        _buffers.back().iov_len -= count;
        _bytes -= count;
    }
    int64_t ByteCount() const override { return _bytes; }
    bool AllowsAliasing() const override { return true; }
    bool WriteAliasedRaw(const void* data, int size) override {
        if (size < 0) return false;
        _buffers.push_back({const_cast<void*>(data), static_cast<size_t>(size)});
        _bytes += size;
        _aliased_bytes += size;
        return true;
    }
    const std::vector<iovec>& buffers() const { return _buffers; }
    size_t aliased_bytes() const { return _aliased_bytes; }

private:
    std::deque<std::array<char, 4096>> _blocks;
    std::vector<iovec> _buffers;
    int64_t _bytes{0};
    size_t _aliased_bytes{0};
};

enum class send_result { done, progress, retry, blocked, failed };

inline constexpr size_t poll_send_budget = 256 * 1024;

// Advance at most one sendmsg. The caller retains the buffers and cursor
// across EAGAIN and supplies another poll budget when the socket is writable.
template<typename Send>
send_result send_buffers(std::vector<iovec>& buffers, size_t& first, size_t max_iov, Send send,
                         size_t byte_budget = std::numeric_limits<size_t>::max()) {
    if (max_iov == 0 || byte_budget == 0) return send_result::failed;
    while (first < buffers.size() && buffers[first].iov_len == 0) ++first;
    if (first == buffers.size()) return send_result::done;

    msghdr message{};
    message.msg_iov = buffers.data() + first;
    message.msg_iovlen = std::min(max_iov, buffers.size() - first);
    // Limit aliased buffers as well as the small Protobuf segments. Restore
    // the final iovec before advancing the cursor, including after EAGAIN.
    iovec* capped = nullptr;
    size_t original_length = 0;
    if (byte_budget != std::numeric_limits<size_t>::max()) {
        for (size_t i = 0; i < message.msg_iovlen; ++i) {
            auto& entry = message.msg_iov[i];
            if (entry.iov_len >= byte_budget) {
                capped = &entry;
                original_length = entry.iov_len;
                entry.iov_len = byte_budget;
                message.msg_iovlen = i + 1;
                break;
            }
            byte_budget -= entry.iov_len;
        }
    }
    const auto written = send(message);
    if (capped) capped->iov_len = original_length;
    if (written < 0) {
        if (errno == EINTR) return send_result::retry;
        if (errno == EAGAIN || errno == EWOULDBLOCK) return send_result::blocked;
        return send_result::failed;
    }
    if (written == 0) return send_result::failed;

    auto remaining = static_cast<size_t>(written);
    while (first < buffers.size() && remaining >= buffers[first].iov_len) {
        remaining -= buffers[first].iov_len;
        ++first;
    }
    if (remaining != 0) {
        if (first == buffers.size()) return send_result::failed;
        buffers[first].iov_base = static_cast<char*>(buffers[first].iov_base) + remaining;
        buffers[first].iov_len -= remaining;
    }
    return first == buffers.size() ? send_result::done : send_result::progress;
}

template<typename Send>
bool write_buffers(std::vector<iovec> buffers, size_t max_iov, Send send) {
    size_t first = 0;
    for (;;) {
        switch (send_buffers(buffers, first, max_iov, send)) {
        case send_result::done: return true;
        case send_result::progress:
        case send_result::retry: break;
        case send_result::blocked:
        case send_result::failed: return false;
        }
    }
}
} // namespace detail

// The message and native encoder's output stay alive until sending finishes or
// the connection drops the queue. Never borrow data from an already-run Done.
class protobuf_frame {
public:
    protobuf_frame(rpc_frame_header header, std::unique_ptr<google::protobuf::Message> message,
                   std::unique_ptr<msg::response_bytes> bytes = {})
      : _header(header), _message(std::move(message)), _bytes(std::move(bytes)) {}
    protobuf_frame(const protobuf_frame&) = delete;
    protobuf_frame& operator=(const protobuf_frame&) = delete;

    bool serialize(size_t expected_size) {
        bool ok;
        {
            google::protobuf::io::CodedOutputStream output(&_output);
            output.EnableAliasing(true);
            ok = _message->SerializeToCodedStream(&output);
            if (ok && _bytes) _bytes->write_to(output);
            ok = ok && !output.HadError();
        } // CodedOutputStream backs up its unused output tail here.
        return ok && static_cast<uint64_t>(_output.ByteCount()) == expected_size;
    }

    std::vector<iovec> buffers() const {
        std::vector<iovec> buffers{{const_cast<rpc_frame_header*>(&_header), sizeof(_header)}};
        buffers.insert(buffers.end(), _output.buffers().begin(), _output.buffers().end());
        return buffers;
    }

    bool write(int fd) const {
        static const auto max_iov = static_cast<size_t>(std::max<long>(1, ::sysconf(_SC_IOV_MAX)));
        return detail::write_buffers(buffers(), max_iov, [fd](const msghdr& message) {
            return ::sendmsg(fd, &message, MSG_NOSIGNAL);
        });
    }
    size_t aliased_bytes() const { return _output.aliased_bytes(); }
    const std::vector<iovec>& body_buffers() const { return _output.buffers(); }

private:
    rpc_frame_header _header;
    std::unique_ptr<google::protobuf::Message> _message;
    std::unique_ptr<msg::response_bytes> _bytes;
    detail::segmented_output _output;
};
} // namespace msg::tcp
