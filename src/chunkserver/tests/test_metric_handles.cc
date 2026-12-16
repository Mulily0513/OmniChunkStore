// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "runtime/observability/metric_handles.h"
#include "runtime/observability/io_metrics.h"
#include <prometheus/histogram.h>
#include <prometheus/registry.h>
#include <cstdio>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <vector>

static void require(bool condition, const char* message) {
    if (!condition) { std::fputs(message, stderr); std::exit(1); }
}

int main() {
    using key = std::tuple<std::string, std::string, bool>;
    for (unsigned iteration = 0; iteration < 3; ++iteration) {
        prometheus::Registry registry;
        auto& family = prometheus::BuildHistogram().Name("test_stage_seconds")
            .Help("Bound-handle correctness").Register(registry);
        observability::metric_handles<key, prometheus::Histogram> handles;
        unsigned bindings = 0;
        auto get = [&](const char* operation, const char* stage, bool error) -> auto& {
            return handles.get(std::tuple{std::string_view(operation), std::string_view(stage), error},
                [&]() -> auto& {
                    ++bindings;
                    return family.Add({{"operation", operation}, {"stage", stage},
                        {"result", error ? "error" : "ok"}},
                        prometheus::Histogram::BucketBoundaries{.25, .5, 1.0});
                });
        };
        // Keys must own temporary label strings, never remember their views.
        prometheus::Histogram* first = nullptr;
        {
            std::string operation = "immutable_prepare", stage = "data_flush";
            first = &get(operation.c_str(), stage.c_str(), false);
            operation.assign(200, 'x'); stage.assign(200, 'y');
        }
        require(first == &get("immutable_prepare", "data_flush", false), "key/handle lifetime failure\n");
        std::vector<std::thread> writers;
        for (unsigned thread = 0; thread < 8; ++thread) {
            writers.emplace_back([&]() {
                for (unsigned i = 0; i < 2000; ++i)
                    get("immutable_prepare", "data_flush", false).Observe(.5);
            });
        }
        for (auto& writer : writers) writer.join();
        get("immutable_prepare", "data_flush", true).Observe(1.0);
        require(bindings == 2, "repeated observations rebound a series\n");
        const auto collected = registry.Collect();
        require(collected.size() == 1 && collected[0].metric.size() == 2, "series cardinality changed\n");
        for (const auto& metric : collected[0].metric) {
            bool error = false;
            for (const auto& label : metric.label) if (label.name == "result") error = label.value == "error";
            require(metric.histogram.sample_count == (error ? 1 : 16000), "concurrent count lost\n");
            require(metric.histogram.sample_sum == (error ? 1.0 : 8000.0), "duration sum changed\n");
        }
        try {
            handles.get(std::tuple{std::string_view("read"), std::string_view("backend_io"), false},
                []() -> prometheus::Histogram& { throw std::runtime_error("bind failure"); });
            require(false, "bind error swallowed\n");
        } catch (const std::runtime_error&) {}
        get("read", "backend_io", false).Observe(.5);
        require(bindings == 3, "failed binding poisoned key\n");
    }
    const uint64_t boundaries[] = {0, 1, 256*1024, 256*1024+1, 1024*1024,
        1024*1024+1, 4*1024*1024, 4*1024*1024+1};
    const char* expected[] = {"empty", "le_256k", "le_256k", "le_1m", "le_1m", "le_4m", "le_4m", "gt_4m"};
    for (unsigned i = 0; i < 8; ++i)
        require(std::string_view(observability::object_size_class(boundaries[i])) == expected[i],
                "payload class boundary failure\n");
    std::puts("Metric handle binding/count/ownership/concurrency regression passed");
}
