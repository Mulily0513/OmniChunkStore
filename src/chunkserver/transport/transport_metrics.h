// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include <cstdint>
#include <prometheus/counter.h>
#include <prometheus/gauge.h>
#include <prometheus/histogram.h>

namespace prometheus { class Registry; }

namespace observability {

class transport_metrics {
public:
    explicit transport_metrics(prometheus::Registry& registry);
    void observe_transport_connect(const char* transport, const uint64_t elapsed_us, const bool success) noexcept;
    void observe_transport_event(const char* transport, const char* event) noexcept;
    void observe_transport_pool_lookup(const char* transport, const bool hit) noexcept;
    void sample_rdma() noexcept;

private:
    prometheus::Family<prometheus::Counter>* transport_connections;
    prometheus::Family<prometheus::Histogram>* transport_connect_duration;
    prometheus::Family<prometheus::Counter>* transport_pool_lookups;
    prometheus::Gauge* rdma_shared_payload_mrs;
};


void set_transport_metrics(transport_metrics* metrics) noexcept;
void observe_transport_connect(const char* transport,
                               uint64_t elapsed_us,
                               bool success) noexcept;
void observe_transport_event(const char* transport, const char* event) noexcept;
void observe_transport_pool_lookup(const char* transport, bool hit) noexcept;

}  // namespace observability
