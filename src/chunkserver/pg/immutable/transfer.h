#pragma once

#include "pg.h"
#include "erasure.h"

namespace immutable::migration {
class transfer : public std::enable_shared_from_this<transfer> {
public:
    enum class sweep { fences, records, complete };
    struct piece {
        osd::immutable_record record;
        std::string payload;
    };
    struct source {
        using key_complete = std::function<void(int, std::optional<pg::export_key>)>;
        using read_complete = std::function<void(int, std::optional<piece>)>;
        std::function<void(sweep, uint64_t ordinal, key_complete)> key;
        std::function<void(ChunkID, read_complete)> read;
    };
    using step_complete = std::function<void(int, bool complete)>;

    transfer(osd::immutable_config, std::vector<source>, std::shared_ptr<pg> target, std::string permit);
    void step(step_complete);

private:
    void scan(step_complete);
    void read(step_complete);
    void install(step_complete);
    void finish(int rc, step_complete);

    osd::immutable_config _config;
    std::vector<source> _sources;
    std::shared_ptr<pg> _target;
    std::string _permit;
    std::array<std::optional<piece>, erasure::max_slots> _pieces;
    sweep _sweep{sweep::fences};
    size_t _scan_source{};
    uint64_t _ordinal{};
    ChunkID _chunk{};
    size_t _read_source{};
    int _error{};
    bool _active{};
};

transfer::source remote_source(std::shared_ptr<google::protobuf::RpcChannel>, osd::migration_read_request route);
using migration_send = std::function<void(osd::migration_read_request,
    std::function<void(int, osd::migration_read_reply&)>)>;
transfer::source peer_source(migration_send, osd::migration_read_request route);
}
