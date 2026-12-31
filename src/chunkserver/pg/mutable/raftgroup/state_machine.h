/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
#pragma once
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "raft_entry.h"
#include "runtime/utils.h"

using stm_complete = std::function<void (void *, int)>;

class state_machine_apply : public utils::context {
public:
    void complete_applied(int proposal_result) {
        _proposal_result = proposal_result;
        complete(0);
    }
    int proposal_result() const { return _proposal_result; }

private:
    int _proposal_result{};
};

class state_machine{
public:
    virtual ~state_machine() = default;

    virtual void apply(std::shared_ptr<const raft::entry> entry, state_machine_apply *complete) = 0;

    virtual bool has_snapshot() const = 0;
    virtual void create_snapshot(stm_complete, void*) = 0;
    virtual void delete_snapshot(stm_complete, void*) = 0;
    virtual std::vector<std::string> snapshot_names(size_t limit) const = 0;
    virtual const std::string* next_snapshot_name() const = 0;
    virtual uint32_t next_snapshot_size() const = 0;
    virtual void read_snapshot_next(char*, stm_complete, void*) = 0;
    virtual void read_snapshot_object(const std::string&, char*, size_t, uint32_t*, stm_complete, void*) = 0;
    virtual int prepare_snapshot_install(raft_index_t, raft_term_t) { return 0; }
    virtual void install_snapshot_object(const std::string&, char*, uint32_t, stm_complete, void*) = 0;
    virtual void finish_snapshot_install(raft_index_t, raft_term_t, stm_complete done, void* arg) {
        done(arg, 0);
    }
};
