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
#include "pg/mutable/raftgroup/append_entry_buffer.h"
#include "pg/mutable/raftgroup/raft.h"
#include "runtime/utils.h"
#include "error.h"
#include "runtime/observability/io_metrics.h"

SPDK_LOG_REGISTER_COMPONENT(entry_buffer)

constexpr int32_t TIMER_APPEND_ENTRIER_BUFFER_USEC = 0;    //微秒

struct flush_complete : public utils::context{
    utils::context* comp;
    append_entries_buffer *buffer;

    flush_complete(utils::context* _complete, append_entries_buffer *_buffer)
    : comp(_complete)
    , buffer(_buffer) {}

    void finish(int res) override {
        comp->complete(res);
        buffer->set_in_progress(false);
    }
};

void append_entries_buffer::enqueue(const msg_appendentries_t* request,
            msg_appendentries_response_t* response,
            utils::context* complete){
    if (_stopping) {
        response->set_success(err::PG_SHUTDOWN);
        response->set_node_id(_raft->raft_get_nodeid());
        complete->complete(err::PG_SHUTDOWN);
        return;
    }
    item_type item{request, response, complete, std::chrono::steady_clock::now()};
    _request.push(std::move(item));
    SPDK_DEBUGLOG(entry_buffer, "append to buffer, pg %s, prev_log_idx %ld, buffer count %ld\n",
            _raft->raft_get_pg_name().c_str(), request->prev_log_idx(), _request.size());
}

void append_entries_buffer::stop(std::function<void()> done) {
    _stopping = true;
    while(!_request.empty()){
       auto item = _request.front();
       _request.pop();
       auto response = item.response;
       auto comp = item.complete;
       response->set_success(err::PG_SHUTDOWN);
       response->set_node_id(_raft->raft_get_nodeid());
       comp->complete(err::PG_SHUTDOWN);
    }
    if (_in_progress) _drained = std::move(done);
    else done();
}

bool append_entries_buffer::do_flush(){
    if (_stopping || _request.empty() || _in_progress || _raft->snapshot_installing())
        return false;

    _in_progress = true;


    auto item = _request.front();
    _request.pop();
    auto request = item.request;
    auto response = item.response;
    auto comp = item.complete;

    observability::observe_stage(
      "raft", "appendentries_follower_queue_wait",
      std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - item.enqueued_at).count(),
      0);

    flush_complete* complete = new flush_complete(comp, this);
    SPDK_DEBUGLOG(entry_buffer, "handle the append entry, pg %s, prev_log_idx %ld, buffer count %ld\n",
            _raft->raft_get_pg_name().c_str(), request->prev_log_idx(), _request.size());

    _raft->raft_recv_appendentries(request->node_id(), request, response, complete);
    return true;
}
