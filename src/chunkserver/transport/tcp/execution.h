// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include <functional>

namespace msg::tcp {
using worker_setup = void (*)() noexcept;

struct execution {
    using task = void (*)(void*);
    // A zero return transfers ownership of the task context to the executor.
    // Without an executor, completions run on the socket worker.
    std::function<int(task, void*)> post_completion;
    worker_setup prepare_worker = nullptr;
};
}
