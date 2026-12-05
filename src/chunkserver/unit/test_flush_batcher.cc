// Copyright (c) 2026 OmniStore contributors. Licensed under Mulan PSL v2.
#include "localstore/core/flush_batcher.h"

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <deque>

static void require(bool ok, const char* message) {
    if (!ok) { std::fprintf(stderr, "%s\n", message); std::exit(EXIT_FAILURE); }
}

int main() {
    using completion = localstore::flush_batcher::completion;
    std::deque<completion> submissions;
    int submitted = 0;
    int acknowledged = 0;
    localstore::flush_batcher batcher([&](completion done) {
        ++submitted;
        submissions.emplace_back(std::move(done));
    });
    auto finish = [&](int result) {
        require(!submissions.empty(), "no physical flush to complete");
        auto done = std::move(submissions.front());
        submissions.pop_front();
        done(result);
    };
    auto success = [&](int rc) {
        require(rc == 0, "successful flush failed");
        ++acknowledged;
    };
    batcher.flush(success);
    for (int i = 0; i < 20; ++i) { batcher.flush(success); }
    require(submitted == 1 && acknowledged == 0, "flush acknowledged before completion");
    finish(0);
    require(submitted == 2 && acknowledged == 1, "late writes joined the in-flight flush");
    finish(0);
    require(submitted == 2 && acknowledged == 21, "pending writes did not share a barrier");

    int failures = 0;
    batcher.flush([&](int rc) { require(rc == -EIO, "flush error lost"); ++failures; });
    batcher.flush(success);
    finish(-EIO);
    require(failures == 1 && acknowledged == 21, "failed barrier acknowledged later writes");
    finish(0);
    require(acknowledged == 22, "queue failed to resume after a failed barrier");

    auto next_phase = [&](int rc) {
        success(rc);
        batcher.flush(success);
    };
    batcher.flush(success); // An in-flight request makes the next two a batch.
    batcher.flush(next_phase);
    batcher.flush(next_phase);
    finish(0);
    const auto before = submitted;
    finish(0);
    require(submitted == before + 1, "reentrant phases were not batched");
    const auto before_ack = acknowledged;
    finish(0);
    require(acknowledged == before_ack + 2, "next-phase callbacks lost");
    require(submissions.empty(), "flush left outstanding work");

    // Immediate submit failure is a legal SPDK submission result.
    localstore::flush_batcher immediate([](completion done) { done(-ENOMEM); });
    int immediate_failures = 0;
    for (int i = 0; i < 3; ++i) {
        immediate.flush([&](int rc) {
            require(rc == -ENOMEM, "synchronous failure lost"); ++immediate_failures;
        });
    }
    require(immediate_failures == 3, "synchronous failure wedged the queue");

    // Model a reactor which drains completed writes before running its next
    // message batch. No timer, sleeps, or weakened persistence ACKs are needed.
    std::deque<std::function<void()>> scheduled;
    std::deque<completion> deferred_submissions;
    int deferred_ack = 0;
    localstore::flush_batcher deferred(
        [&](completion done) { deferred_submissions.emplace_back(std::move(done)); },
        [&](auto run) { scheduled.emplace_back(std::move(run)); });
    auto dispatch = [&]() {
        require(!scheduled.empty(), "no deferred dispatch");
        auto run = std::move(scheduled.front()); scheduled.pop_front(); run();
    };
    auto deferred_finish = [&](int rc) {
        require(!deferred_submissions.empty(), "no deferred physical flush");
        auto done = std::move(deferred_submissions.front());
        deferred_submissions.pop_front(); done(rc);
    };
    auto deferred_success = [&](int rc) {
        require(rc == 0, "deferred flush failed"); ++deferred_ack;
    };
    for (int i = 0; i < 20; ++i) deferred.flush(deferred_success);
    require(scheduled.size() == 1 && deferred_submissions.empty() && deferred_ack == 0,
            "deferred writes submitted/acknowledged early or dispatch duplicated");
    dispatch();
    require(deferred_submissions.size() == 1 && deferred_ack == 0,
            "same-poll writes did not share a barrier");
    deferred.flush(deferred_success); // Arrives after physical submission.
    deferred_finish(0);
    require(deferred_ack == 20 && scheduled.size() == 1 && deferred_submissions.empty(),
            "late arrival inherited an in-flight barrier");
    dispatch(); deferred_finish(0);
    require(deferred_ack == 21, "late arrival was not acknowledged by its own barrier");

    int deferred_errors = 0;
    for (int i = 0; i < 3; ++i) {
        deferred.flush([&](int rc) {
            require(rc == -EIO, "deferred error lost"); ++deferred_errors;
            deferred.flush(deferred_success); // Next phase, never share failed barrier.
        });
    }
    dispatch(); deferred_finish(-EIO);
    require(deferred_errors == 3 && deferred_ack == 21 && scheduled.size() == 1,
            "deferred failure propagation or reentrant batching failed");
    dispatch(); deferred_finish(0);
    require(deferred_ack == 24 && scheduled.empty() && deferred_submissions.empty(),
            "deferred next phase did not drain");

    int deferred_submit_failures = 0;
    localstore::flush_batcher deferred_immediate(
        [](completion done) { done(-ENOMEM); },
        [&](auto run) { scheduled.emplace_back(std::move(run)); });
    deferred_immediate.flush([&](int rc) {
        require(rc == -ENOMEM, "deferred synchronous failure lost");
        ++deferred_submit_failures;
    });
    dispatch();
    require(deferred_submit_failures == 1 && scheduled.empty(),
            "deferred synchronous failure wedged the queue");
    std::puts("Flush batching durability regression passed");
    return 0;
}
