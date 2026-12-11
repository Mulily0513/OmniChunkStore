#pragma once

#include <stdexcept>

namespace msg::rdma {

class unavailable : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

}
