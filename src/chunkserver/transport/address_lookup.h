// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <netdb.h>
#include <signal.h>
#include <string>
#include <utility>

namespace msg {
struct address_lookup {
    address_lookup(std::string address, uint16_t port)
      : host(std::move(address)), service(std::to_string(port)) {
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;
        hints.ai_flags = AI_NUMERICSERV;
        request.ar_name = host.c_str();
        request.ar_service = service.c_str();
        request.ar_request = &hints;
    }

    static bool start_async(const std::shared_ptr<address_lookup>& lookup) {
        // The library notification owns DNS state until libc finishes.
        // Transport callbacks stay on their SPDK owner.
        auto* owner = new std::shared_ptr<address_lookup>(lookup);
        sigevent event{};
        event.sigev_notify = SIGEV_THREAD;
        event.sigev_value.sival_ptr = owner;
        event.sigev_notify_function = [](sigval value) {
            auto pending = std::unique_ptr<std::shared_ptr<address_lookup>>(
                static_cast<std::shared_ptr<address_lookup>*>(value.sival_ptr));
            (*pending)->ready.store(true, std::memory_order_release);
        };
        gaicb* requests[]{&lookup->request};
        if (::getaddrinfo_a(GAI_NOWAIT, requests, 1, &event) == 0) return true;
        delete owner;
        return false;
    }

    ~address_lookup() {
        if (request.ar_result) ::freeaddrinfo(request.ar_result);
    }

    const std::string host;
    const std::string service;
    addrinfo hints{};
    gaicb request{};
    std::atomic<bool> ready{false};
};

} // namespace msg
