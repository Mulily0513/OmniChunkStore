#pragma once

#include "raft_types.h"
#include <string>

enum raft_logtype_e {
    RAFT_LOGTYPE_WRITE = 0,
    RAFT_LOGTYPE_DELETE = 1,
    RAFT_LOGTYPE_ADD_NONVOTING_NODE = 2,
    RAFT_LOGTYPE_CONFIGURATION = 3,
    RAFT_LOGTYPE_NOOP = 4,
};

namespace raft {

struct entry {
    raft_term_t term = 0;
    raft_index_t index = 0;
    int32_t type = RAFT_LOGTYPE_WRITE;
    std::string metadata;
    std::string payload;
};

}
