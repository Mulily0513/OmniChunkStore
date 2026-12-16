// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include <cstdint>

namespace prometheus { class Registry; }

namespace observability {

void start_pg_request_metrics(prometheus::Registry& registry);
void stop_pg_request_metrics() noexcept;
void observe_pg_request(const char* operation, uint64_t elapsed_us, uint64_t bytes, int result) noexcept;

} // namespace observability
