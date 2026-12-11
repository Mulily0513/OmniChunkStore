// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "pg/immutable/pg.h"
#include <cstdio>

int main() {
    osd::immutable_config config;
    config.set_epoch(7);
    config.add_members(2);
    osd::immutable_replica_request request;
    request.set_epoch(7);
    request.set_primary(2);
    if (immutable::replica_status(false, config, request) != 0 ||
        immutable::replica_status(true, config, request) != -EAGAIN) {
        std::fputs("frozen PG must report retryable unavailability, never deletion\n", stderr);
        return 1;
    }
    request.set_phase(osd::immutable_replica_request::VERIFY);
    if (immutable::replica_status(false, config, request, true) != -EAGAIN) return 1;
    request.set_phase(osd::immutable_replica_request::DECISION_VERIFY);
    if (immutable::replica_status(false, config, request) != -EAGAIN ||
        immutable::replica_status(true, config, request, true) != -EAGAIN ||
        immutable::replica_status(false, config, request, true) != 0) return 1;
    request.set_epoch(6);
    if (immutable::replica_status(false, config, request, true) != -EAGAIN) return 1;
    request.set_phase(osd::immutable_replica_request::VERIFY);
    request.set_epoch(7);
    request.set_primary(1);
    if (immutable::replica_status(false, config, request) != -EAGAIN) return 1;
    config.clear_members();
    if (immutable::replica_status(false, config, request) != -EAGAIN) return 1;
    const auto empty = immutable::pg::digest("");
    const unsigned char expected[] = {
        0xe3,0xb0,0xc4,0x42,0x98,0xfc,0x1c,0x14,0x9a,0xfb,0xf4,0xc8,0x99,0x6f,0xb9,0x24,
        0x27,0xae,0x41,0xe4,0x64,0x9b,0x93,0x4c,0xa4,0x95,0x99,0x1b,0x78,0x52,0xb8,0x55};
    if (empty != std::string(reinterpret_cast<const char*>(expected), sizeof(expected)) ||
        immutable::pg::digest("A") == immutable::pg::digest("B") ||
        immutable::pg::digest(std::string("a\0b", 3)) == immutable::pg::digest("a")) {
        std::fputs("immutable SHA-256 contract failed\n", stderr);
        return 1;
    }
    return 0;
}
