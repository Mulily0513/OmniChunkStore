/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
#pragma once

#include <arpa/inet.h>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <sys/socket.h>
#include <unistd.h>

namespace msg::tcp {

constexpr uint32_t rpc_magic = 0x46525443U; // FRTC
constexpr uint16_t rpc_version = 1U;
constexpr uint16_t rpc_flag_response = 1U << 0;
constexpr uint32_t rpc_max_service_len = 256U;
constexpr uint32_t rpc_max_method_len = 256U;
constexpr uint32_t rpc_max_body_len = 64U * 1024U * 1024U;

struct rpc_frame_header {
    uint32_t magic;
    uint16_t version;
    uint16_t flags;
    uint64_t request_id;
    uint32_t service_len;
    uint32_t method_len;
    uint32_t body_len;
    uint32_t status;
} __attribute__((packed));

inline uint64_t host_to_network64(const uint64_t value) noexcept {
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    return (static_cast<uint64_t>(htonl(static_cast<uint32_t>(value))) << 32U) |
           htonl(static_cast<uint32_t>(value >> 32U));
#else
    return value;
#endif
}

inline uint64_t network_to_host64(const uint64_t value) noexcept {
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    return (static_cast<uint64_t>(ntohl(static_cast<uint32_t>(value))) << 32U) |
           ntohl(static_cast<uint32_t>(value >> 32U));
#else
    return value;
#endif
}

inline bool read_full(const int fd, void* buffer, const size_t length) noexcept {
    auto* cursor = static_cast<uint8_t*>(buffer);
    size_t remaining = length;
    while (remaining > 0) {
        const auto rc = ::recv(fd, cursor, remaining, MSG_WAITALL);
        if (rc == 0) {
            return false;
        }
        if (rc < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        cursor += rc;
        remaining -= static_cast<size_t>(rc);
    }
    return true;
}

inline bool write_full(const int fd, const void* buffer, const size_t length) noexcept {
    const auto* cursor = static_cast<const uint8_t*>(buffer);
    size_t remaining = length;
    while (remaining > 0) {
        const auto rc = ::send(fd, cursor, remaining, MSG_NOSIGNAL);
        if (rc < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        if (rc == 0) {
            return false;
        }
        cursor += rc;
        remaining -= static_cast<size_t>(rc);
    }
    return true;
}

inline rpc_frame_header make_header(
  const uint16_t flags,
  const uint64_t request_id,
  const uint32_t service_len,
  const uint32_t method_len,
  const uint32_t body_len,
  const uint32_t status = 0) noexcept {
    return rpc_frame_header{
      htonl(rpc_magic),
      htons(rpc_version),
      htons(flags),
      host_to_network64(request_id),
      htonl(service_len),
      htonl(method_len),
      htonl(body_len),
      htonl(status)};
}

inline bool decode_header(
  const rpc_frame_header& wire,
  uint16_t* flags,
  uint64_t* request_id,
  uint32_t* service_len,
  uint32_t* method_len,
  uint32_t* body_len,
  uint32_t* status) noexcept {
    if (ntohl(wire.magic) != rpc_magic ||
        ntohs(wire.version) != rpc_version) {
        return false;
    }

    const auto decoded_service_len = ntohl(wire.service_len);
    const auto decoded_method_len = ntohl(wire.method_len);
    const auto decoded_body_len = ntohl(wire.body_len);
    if (decoded_service_len > rpc_max_service_len ||
        decoded_method_len > rpc_max_method_len ||
        decoded_body_len > rpc_max_body_len) {
        return false;
    }

    if (flags) {
        *flags = ntohs(wire.flags);
    }
    if (request_id) {
        *request_id = network_to_host64(wire.request_id);
    }
    if (service_len) {
        *service_len = decoded_service_len;
    }
    if (method_len) {
        *method_len = decoded_method_len;
    }
    if (body_len) {
        *body_len = decoded_body_len;
    }
    if (status) {
        *status = ntohl(wire.status);
    }
    return true;
}

} // namespace msg::tcp
