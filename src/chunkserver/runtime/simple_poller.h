/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
#pragma once

#include <spdk/log.h>
#include <spdk/thread.h>
#include <exception>
#include <new>

namespace utils {

// The owner must stop the poller before publishing destruction to another
// thread. Callers schedule whole lifecycle operations, never a message that
// captures the address of this member.
class simple_poller {
public:
    explicit simple_poller(::spdk_thread* owner = ::spdk_get_thread()) noexcept : _owner(owner) {}
    simple_poller(const simple_poller&) = delete;
    simple_poller& operator=(const simple_poller&) = delete;

    ~simple_poller() noexcept { unregister_poller(); }

    void register_poller(::spdk_poller_fn fn, void* arg, uint64_t period, const char* name) {
        require_owner();
        if (_poller) {
            SPDK_ERRLOG("SPDK poller registered twice: %s\n", name);
            std::terminate();
        }
        _poller = ::spdk_poller_register_named(fn, arg, period, name);
        if (!_poller) throw std::bad_alloc{};
    }

    void unregister_poller() noexcept {
        if (!_poller) return;
        require_owner();
        ::spdk_poller_unregister(&_poller);
    }

private:
    void require_owner() const noexcept {
        if (!_owner || _owner != ::spdk_get_thread()) {
            SPDK_ERRLOG("SPDK poller lifecycle attempted outside its owner thread\n");
            std::terminate();
        }
    }

    ::spdk_thread* const _owner;
    ::spdk_poller* _poller{};
};

} // namespace utils
