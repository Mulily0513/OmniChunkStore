// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include <spdk/env.h>
#include <spdk/thread.h>

namespace runtime {
class spdk_executor {
public:
    explicit spdk_executor(spdk_thread* thread) noexcept : _thread(thread) {}

    int operator()(spdk_msg_fn task, void* arg) const noexcept {
        return spdk_thread_send_msg(_thread, task, arg);
    }

private:
    spdk_thread* _thread;
};

inline void prepare_blocking_worker() noexcept {
    spdk_unaffinitize_thread();
}
}
