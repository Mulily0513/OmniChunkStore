// SPDX-License-Identifier: MulanPSL-2.0

#include "raft.h"
#include "raft_error.h"
#include "error.h"
#include "runtime/md5.h"
#include "spdk/log.h"

class write_ctx;
static void write_snapshot(write_ctx *wc);

using write_complete = std::function<void (int rerrno)>;
class write_ctx : public utils::context{
public:
    struct object_info{
        std::string object_name;
        char *buf;
        std::size_t size;
    };
    write_ctx(int count, raft_server_t* raft, write_complete cb_fn)
    : utils::context(false)
    , _count(count)
    , _num(0)
    , _rerrno(0)
    , _raft(raft)
    , _fn(std::move(cb_fn)) {}

    ~write_ctx(){
        for(auto &obj : _objects){
            spdk_free(obj.buf);
        }
    }

    void finish_del(int rerrno) override {
        ++_num;
        if (!_rerrno && rerrno)
            _rerrno = rerrno;
        if (_num != _count && _num % SNAPSHOT_MAX_CONCURRENT != 0)
            return;
        if (_rerrno || _num == _count) {
            auto done = std::move(_fn);
            const int rc = _rerrno;
            delete this;
            done(rc);
            return;
        }
        write_snapshot(this);
    }

    void finish(int) override {}

    bool add_object(const std::string& object_name, const std::string& data) {
        char* buf = nullptr;
        if (!data.empty()) {
            buf = static_cast<char*>(spdk_zmalloc(data.size(), 0x1000, nullptr,
                SPDK_ENV_LCORE_ID_ANY, SPDK_MALLOC_DMA));
            if (!buf)
                return false;
            memcpy(buf, data.data(), data.size());
        }
        _objects.emplace_back(object_info{object_name, buf, data.size()});
        return true;
    }

    void abort(int rc) {
        auto done = std::move(_fn);
        delete this;
        done(rc);
    }

    int _count;
    int _num;
    std::vector<object_info> _objects;
    int _rerrno;
    raft_server_t* _raft;
    write_complete _fn;
};

static void write_snapshot(write_ctx *wc){
    if (wc->_count == 0) {
        wc->abort(0);
        return;
    }
    int num = std::min(wc->_count - wc->_num, SNAPSHOT_MAX_CONCURRENT);
    auto store = wc->_raft->get_machine()->get_object_store();
    const int start = wc->_num;

    auto write_done = [](void *arg, int obj_errno){
        write_ctx *wct = (write_ctx *)arg;
        wct->complete(obj_errno);
    };

    for(int i = 0; i < num; i++){
        const auto& object = wc->_objects[start + i];
        SPDK_DEBUGLOG(pg_group, "pg: %lu.%lu, write object %s size %ld\n",
                wc->_raft->raft_get_pool_id(), wc->_raft->raft_get_pg_id(), object.object_name.c_str(), object.size);
        store->write(object.object_name, 0, object.buf, object.size, write_done, wc);
    }
}

int raft_server_t::raft_recv_installsnapshot(raft_node_id_t node_id,
                              const installsnapshot_request* request,
                              installsnapshot_response *response,
                              utils::context* complete){
    SPDK_NOTICELOG("recvd installsnapshot_request from node %d pg: %lu.%lu term: %ld current_term: %ld  last_idx: %ld \
          last_term: %ld done: %d  object_size %d\n",
          request->node_id(),
          request->pool_id(), request->pg_id(),
          request->term(),
          raft_get_current_term(),
          request->last_idx(),
          request->last_term(),
          request->done(),
          request->objects_size());

    response->set_node_id(raft_get_nodeid());
    response->set_success(0);

    if (raft_get_op_state() == raft_op_state::RAFT_DOWN ||
        raft_get_op_state() == raft_op_state::RAFT_DELETE || _snapshot_installing ||
        _core.apply_pending() || _core.checkpoint_pending() || _core.log().busy() ||
        _append_entries_buffer.in_progress()) {
        response->set_term(raft_get_current_term());
        response->set_success(-EBUSY);
        complete->complete(-EBUSY);
        return -EBUSY;
    }

    const auto plan = _core.plan_snapshot_chunk(request->last_idx(), request->last_term(), request->term());
    if (plan == raft::snapshot_chunk::reject) {
        response->set_term(raft_get_current_term());
        response->set_success(-EINVAL);
        complete->complete(-EINVAL);
        return -EINVAL;
    }
    if (request->term() > raft_get_current_term())
        raft_set_current_term(request->term());
    response->set_term(raft_get_current_term());
    if (!raft_is_follower())
        raft_become_follower();
    raft_set_current_leader(node_id);

    if (!_core.term_is_durable()) {
        persist_observed_term();
        response->set_success(-EAGAIN);
        complete->complete(-EAGAIN);
        return -EAGAIN;
    }

    _snapshot_installing = true;
    _driver_work.begin();
    auto finish_install = [this, response, complete](int rc) {
        response->set_term(raft_get_current_term());
        response->set_success(rc ? rc : 1);
        complete->complete(rc);
        _snapshot_installing = false;
        _driver_work.finish();
    };
    auto write_fn = [this, response, finish_install, node_id, done = request->done(), index = request->last_idx(), term = request->last_term(), request_term = request->term()](int rerrno){
        SPDK_NOTICELOG(
          "pg: %lu.%lu, installsnapshot write_fn done=%d index=%ld term=%ld rerrno=%d\n",
          _pool_id, _pg_id, done, index, term, rerrno);
        if (rerrno) {
            finish_install(rerrno);
            return;
        }

        auto finish = [this, response, finish_install, request_term, node_id](int rc) {
            if (!rc && !owns_follower_completion(request_term, node_id))
                rc = -EAGAIN;
            if (!rc) {
                const auto now = utils::get_time();
                raft_set_election_timer(now);
                response->set_lease(now + _election_timeout);
            }
            finish_install(rc);
        };
        if (!done) {
            finish(0);
            return;
        }

        // Preserve the old log until all installed object data is durable.
        storage_flush(core_sharded::get_core_sharded().this_shard_id(),
          [this, index, term, request_term, node_id, finish = std::move(finish)](int rc) mutable {
              if (rc || !owns_follower_completion(request_term, node_id)) {
                  finish(rc ? rc : -EAGAIN);
                  return;
              }
              persist_snapshot_boundary(index, term, raft::snapshot_marker::reset_pending,
                [this, index, term, finish = std::move(finish)](int marker_rc) mutable {
                    if (marker_rc) {
                        finish(marker_rc);
                        return;
                    }
                    finish_snapshot_reset(index, term, std::move(finish));
                });
          });
    };
    auto object_size = request->objects_size();
    write_ctx *wc = new write_ctx(object_size, this, std::move(write_fn));

    for(int i = 0; i < object_size; i++){
        const object_data_info& object = request->objects(i);
        if (!wc->add_object(object.obj_name(), object.data())) {
            wc->abort(-ENOMEM);
            return -ENOMEM;
        }
    }

    if (plan == raft::snapshot_chunk::resume) {
        write_snapshot(wc);
        return 0;
    }
    persist_snapshot_boundary(request->last_idx(), request->last_term(), raft::snapshot_marker::receiving,
      [this, wc, index = request->last_idx(), term = request->last_term(),
       request_term = request->term(), node_id](int rc) {
          if (rc) {
              wc->abort(rc);
              return;
          }
          _core.begin_snapshot_receive(index, term);
          if (!owns_follower_completion(request_term, node_id)) {
              wc->abort(-EAGAIN);
              return;
          }
          write_snapshot(wc);
      });

    return 0;
}

void raft_server_t::fail_snapshot_transfer(raft_node_id_t target, uint64_t generation)
{
    if (!owns_snapshot_reply(target, generation))
        return;
    _driver_work.begin();
    _recovery_delete([this, target](void*, int rc) {
        if (rc)
            SPDK_ERRLOG("pg %lu.%lu snapshot cleanup failed: %d\n", _pool_id, _pg_id, rc);
        free_object_recovery();
        if (auto node = raft_get_cfg_node(target)) {
            node->raft_set_suppress_heartbeats(false);
            node->raft_node_set_recovering(false);
        }
        _driver_work.finish();
    }, nullptr);
}

void raft_server_t::_recovery_delete(recovery_op_complete cb_fn, void* arg){
    if (!_obr) {
        cb_fn(arg, 0);
        return;
    }
    // Deletion reuses the snapshot iterator. Stop admitting replies before
    // the iterator is reset, while _obr still blocks another transfer.
    _core.end_snapshot_transfer();
    _driver_work.begin();
    _obr->recovery_delete(
      [this, keep_alive = shared_from_this(), done = std::move(cb_fn)](void* arg, int rc) {
          done(arg, rc);
          _driver_work.finish();
      }, arg);
}

int raft_server_t::raft_process_installsnapshot_reply(installsnapshot_response *rsp){
    SPDK_NOTICELOG("recvd installsnapshot_response in pg: %lu.%lu from node %d term: %ld current_term: %ld success: %d\n",
             _pool_id, _pg_id, rsp->node_id(), rsp->term(), raft_get_current_term(), rsp->success());
    const auto generation = snapshot_transfer_generation();
    if (!owns_snapshot_reply(rsp->node_id(), generation))
        return 1;

    auto node = raft_get_cfg_node(rsp->node_id());
    if(!node){
        SPDK_INFOLOG(pg_group, "not find node %d in cfg nodes\n", rsp->node_id());
        fail_snapshot_transfer(rsp->node_id(), generation);
        return 1;
    }

    auto abort_transfer = [this, target = rsp->node_id(), generation] {
        fail_snapshot_transfer(target, generation);
    };

    auto snap_end = [this, node](void*, int rc) {
        if (rc)
            SPDK_ERRLOG("pg %lu.%lu snapshot cleanup failed: %d\n", _pool_id, _pg_id, rc);
        free_object_recovery();
        node->raft_set_suppress_heartbeats(false);
        if (raft_is_leader() && raft_get_op_state() == raft_op_state::RAFT_ACTIVE &&
            raft_get_cfg_node(node->raft_node_get_id()) == node)
            dispatch_recovery(node);
        else
            node->raft_node_set_recovering(false);
    };

    if (!raft_is_leader()){
        abort_transfer();
        return err::PG_NOT_LEADER;
    }

    if (raft_get_current_term() < rsp->term()){
        raft_set_current_term(rsp->term());
        raft_become_follower();
        raft_set_current_leader(-1);
        SPDK_ERRLOG("node %d change from leader to follow: node id %d term %ld\n",
                raft_get_nodeid(), node->raft_node_get_id(), rsp->term());
        abort_transfer();
        return err::PG_NOT_LEADER;
    }
    else if (raft_get_current_term() != rsp->term()){
        abort_transfer();
        return 1;
    }

    if(rsp->success() != 1){
        abort_transfer();
        return 1;
    }

    const bool final = _obr->iter_is_end();
    if (!_core.acknowledge_snapshot(rsp->node_id(), generation, rsp->term(), final, node->progress())) {
        abort_transfer();
        return 1;
    }
    node->raft_node_set_lease(rsp->lease());
    SPDK_NOTICELOG(
      "pg: %lu.%lu, installsnapshot reply from node %d iter_end=%d next_idx=%ld match_idx=%ld\n",
      _pool_id, _pg_id, rsp->node_id(), final,
      node->raft_node_get_next_idx(), node->raft_node_get_match_idx());
    if(final){
        SPDK_NOTICELOG("pg %lu.%lu, snapshot is end.\n", _pool_id, _pg_id);
        _recovery_delete(snap_end, nullptr);
    }else{
        int res = raft_send_snapshot_check(node);
        if(res != err::E_SUCCESS){
            abort_transfer();
            SPDK_ERRLOG("pg: %lu.%lu, send snapshot_check_request failed, rerrno: %d\n", _pool_id, _pg_id, res);
            return 1;
        }
    }

    return 0;
}

class objects_read;
using objects_read_complete = std::function<void (int rerrno)>;
struct read_object_ctx{
    size_t idx;
    char* buf;
    objects_read *obr;
    objects_read_complete cb_fn;
};

static constexpr uint32_t object_unit_size = 4 * 1024 * 1024;

class objects_read {
public:
    objects_read(
            const snapshot_check_request* request,
            snapshot_check_response *response,
            utils::context* complete,
            raft_server_t *raft)
    : _response(response)
    , _complete(complete)
    , _raft(raft)
    , _idx(0) {
        auto object_num = request->object_names_size();
        for(int i = 0; i < object_num; i++){
            auto object_name = request->object_names(i);
            _object_names.emplace_back(std::move(object_name));
        }
    }

    void read(read_object_ctx * ctx){
        ctx->idx = get_iter_idx();
        auto obj_name = iter_next_name();

        auto obs = _raft->get_machine()->get_object_store();
        if(!obs->is_exist(obj_name)){
            SPDK_DEBUGLOG(pg_group, "pg: %lu.%lu, object %s is not exist\n", _raft->raft_get_pool_id(), _raft->raft_get_pg_id(), obj_name.c_str());
            auto object = _response->add_objects();
            object->set_obj_name(obj_name);
            object->set_exist(false);
            read_continue(ctx, -ENOENT);
        }else{
            obs->read(obj_name, 0, ctx->buf, object_unit_size, read_continue, ctx);
        }
    }

    void first_read(objects_read_complete cb_fn){
        iter_start();
        if(iter_is_end()){
            cb_fn(0);
            return;
        }
        char* buf = (char*)spdk_zmalloc(object_unit_size, 0x1000, NULL, SPDK_ENV_LCORE_ID_ANY, SPDK_MALLOC_DMA);
        if (!buf) {
            cb_fn(-ENOMEM);
            return;
        }
        read_object_ctx * ctx = new read_object_ctx{.buf = buf, .obr = this, .cb_fn = std::move(cb_fn)};
        read(ctx);
    }

    static void read_continue(void *arg, int objerrno) {
        read_object_ctx *ctx = (read_object_ctx *)arg;
        if(objerrno != 0 && objerrno != -ENOENT){
            ctx->cb_fn(objerrno);
            spdk_free(ctx->buf);
            delete ctx;
            return;
        }
        if(objerrno == 0){
            auto obj_name = ctx->obr->get_iter_name(ctx->idx);
            auto object = ctx->obr->get_response()->add_objects();
            object->set_obj_name(obj_name);
            object->set_exist(true);
            auto hash_val = utils::md5(ctx->buf, object_unit_size);
            object->set_data_hash(hash_val);

            SPDK_DEBUGLOG(pg_group, "pg: %lu.%lu, object %s\n",
                    ctx->obr->_raft->raft_get_pool_id(), ctx->obr->_raft->raft_get_pg_id(), obj_name.c_str());
            memset(ctx->buf, 0, object_unit_size);
        }

        if(!ctx->obr->iter_is_end()){
            ctx->obr->read(ctx);
            return;
        }

        ctx->cb_fn(0);
        spdk_free(ctx->buf);
        delete ctx;
    }

    void iter_start() { _idx = 0; }


    std::string& iter_next_name() { return _object_names[_idx++]; }

    bool iter_is_end() { return _idx == _object_names.size(); }
    std::string& get_iter_name(size_t index)  { return _object_names[index]; }
    size_t get_iter_idx() { return _idx; }

    snapshot_check_response* get_response(){
        return _response;
    }
// private:
    std::vector<std::string> _object_names;
    snapshot_check_response *_response;
    utils::context* _complete;
    raft_server_t *_raft;
    size_t _idx;
};



int raft_server_t::raft_recv_snapshot_check(raft_node_id_t node_id,
                              const snapshot_check_request* request,
                              snapshot_check_response *response,
                              utils::context* complete){
    SPDK_NOTICELOG("recvd snapshot_check_request from node %d pg: %lu.%lu term: %ld current_term: %ld\n",
          request->node_id(),
          request->pool_id(), request->pg_id(),
          request->term(),
          raft_get_current_term());

    response->set_node_id(raft_get_nodeid());
    response->set_success(0);

    const auto term = request->term();
    if (term < raft_get_current_term() ||
        raft_get_op_state() == raft_op_state::RAFT_DOWN ||
        raft_get_op_state() == raft_op_state::RAFT_DELETE) {
        response->set_term(raft_get_current_term());
        response->set_success(-EAGAIN);
        complete->complete(-EAGAIN);
        return -EAGAIN;
    }
    if (term > raft_get_current_term())
        raft_set_current_term(term);
    response->set_term(raft_get_current_term());
    if (!raft_is_follower())
        raft_become_follower();
    raft_set_current_leader(node_id);

    if (!_core.term_is_durable()) {
        persist_observed_term();
        response->set_success(raft_error::SNAPSHOT_WAIT_APPLY);
        complete->complete(raft_error::SNAPSHOT_WAIT_APPLY);
        return 0;
    }

    SPDK_DEBUGLOG(pg_group, "pg: %lu.%lu, _commit_idx: %ld _last_applied_idx: %ld\n",
            request->pool_id(), request->pg_id(), raft_get_commit_idx(), raft_get_last_applied_idx());
    if (!_snapshot_installing && !_core.apply_pending() && raft_get_commit_idx() == raft_get_last_applied_idx()) {
        response->set_success(1);
        SPDK_NOTICELOG(
          "pg: %lu.%lu, snapshot_check ready commit_idx=%ld last_applied_idx=%ld object_num=%d\n",
          _pool_id, _pg_id, raft_get_commit_idx(), raft_get_last_applied_idx(),
          request->object_names_size());
        auto obr = std::make_shared<objects_read>(request, response, complete, this);
        _driver_work.begin();
        obr->first_read(
          [this, keep_alive = shared_from_this(), obr, complete, response, term, node_id](int rc) {
              if (!rc && !owns_follower_completion(term, node_id))
                  rc = -EAGAIN;
              if (rc) {
                  response->set_success(rc);
                  response->set_term(raft_get_current_term());
              } else {
                  const auto now = utils::get_time();
                  raft_set_election_timer(now);
                  response->set_lease(now + _election_timeout);
              }
              complete->complete(rc);
              _driver_work.finish();
          });
    }else{
        SPDK_NOTICELOG(
          "pg: %lu.%lu, snapshot_check wait apply commit_idx=%ld last_applied_idx=%ld\n",
          _pool_id, _pg_id, raft_get_commit_idx(), raft_get_last_applied_idx());
        response->set_success(raft_error::SNAPSHOT_WAIT_APPLY);
        complete->complete(raft_error::SNAPSHOT_WAIT_APPLY);
    }
    return 0;
}

class read_ctx;
static void read_snapshot(read_ctx* rc);

class read_ctx : public utils::context{
public:
    struct object_info{
        object_info() = default;

        object_info(const std::string &_obj_name, const std::string &_follower_data_hash)
        : obj_name(_obj_name)
        , buf(nullptr)
        , follower_data_hash(_follower_data_hash) {}

        object_info(const object_info& obj)
        : obj_name(obj.obj_name)
        , buf(obj.buf)
        , follower_data_hash(obj.follower_data_hash) {}

        object_info& operator=(const object_info& obj) {
            obj_name = obj.obj_name;
            buf = obj.buf;
            follower_data_hash = obj.follower_data_hash;
            return *this;
        }

        std::string obj_name;
        char *buf;
        std::string follower_data_hash;
    };

    read_ctx(int count, raft_server_t* raft, raft_node_id_t node_id)
    : utils::context(false)
    , _count(count)
    , _num(0)
    , _rerrno(0)
    , _raft(raft)
    , _node_id(node_id)
    , _generation(raft->snapshot_transfer_generation()) {
        _raft->_driver_work.begin();
    }

    ~read_ctx(){
        for(auto &[_, obj] : objects){
            spdk_free(obj.buf);
        }
        _raft->_driver_work.finish();
    }

    void handle_end() {
        _raft->_recovery_delete([this](void*, int) {
            _raft->free_object_recovery();
            if (auto node = _raft->raft_get_cfg_node(_node_id)) {
                node->raft_set_suppress_heartbeats(false);
                node->raft_node_set_recovering(false);
            }
            delete this;
        }, nullptr);
    }

    bool send_snapshot(){
        const auto boundary = _raft->_core.snapshot_to_send(_node_id, _generation);
        if (!boundary || !_raft->owns_leader_completion(boundary->leader_term))
            return false;
        installsnapshot_request *snapshot = new installsnapshot_request();
        snapshot->set_node_id(_raft->raft_get_nodeid());
        snapshot->set_pool_id(_raft->raft_get_pool_id());
        snapshot->set_pg_id(_raft->raft_get_pg_id());
        snapshot->set_term(boundary->leader_term);
        snapshot->set_last_idx(boundary->index);
        snapshot->set_last_term(boundary->snapshot_term);
        if(_raft->get_object_recovery()->iter_is_end())
            snapshot->set_done(true);
        else
            snapshot->set_done(false);
        int obj_num = 0;
        for(auto &[obj_name, obj] : objects){
            if(obj.follower_data_hash.size() == 0){
                auto object = snapshot->add_objects();
                object->set_obj_name(obj_name);
                object->set_data(obj.buf, object_unit_size);
                obj_num++;
                SPDK_DEBUGLOG(pg_group, "pg: %lu.%lu, obj name %s , data size %lu\n", _raft->raft_get_pool_id(),
                        _raft->raft_get_pg_id(), obj_name.c_str(), object->data().size());
            }else{
                auto hash_val = utils::md5(obj.buf, object_unit_size);
                if(hash_val != obj.follower_data_hash){
                    auto object = snapshot->add_objects();
                    object->set_obj_name(obj_name);
                    object->set_data(obj.buf, object_unit_size);
                    obj_num++;
                    SPDK_DEBUGLOG(pg_group, "pg: %lu.%lu, obj name %s , data size %lu\n",
                        _raft->raft_get_pool_id(), _raft->raft_get_pg_id(), obj_name.c_str(),
                        object->data().size());
                }
            }
        }
        SPDK_NOTICELOG(
          "pg: %lu.%lu, send_snapshot to node %d obj_num=%d done=%d iter_end=%d iter_idx=%lu\n",
          _raft->raft_get_pool_id(), _raft->raft_get_pg_id(), _node_id, obj_num,
          snapshot->done(), _raft->get_object_recovery()->iter_is_end(),
          _raft->get_object_recovery()->get_iter_idx());
        if(obj_num == 0 && !_raft->get_object_recovery()->iter_is_end()){
            delete snapshot;
            auto node = _raft->raft_get_cfg_node(_node_id);
            if(!node){
                SPDK_ERRLOG("pg: %lu.%lu, not contain the node %d\n",
                        _raft->raft_get_pool_id(), _raft->raft_get_pg_id(), _node_id);
                return false;
            }
            auto res = _raft->raft_send_snapshot_check(node);
            if(res != err::E_SUCCESS){
                SPDK_ERRLOG("pg: %lu.%lu, send installsnapshot_request failed, rerrno: %d\n",
                        _raft->raft_get_pool_id(), _raft->raft_get_pg_id(), res);
                return false;
            }
        }else{
            SPDK_DEBUGLOG(pg_group, "pg: %lu.%lu, send_snapshot to node %d\n",
                    _raft->raft_get_pool_id(), _raft->raft_get_pg_id(), _node_id);
            auto res = _raft->raft_send_installsnapshot(snapshot, _node_id);
            if(res != err::E_SUCCESS){
                SPDK_ERRLOG("pg: %lu.%lu, send installsnapshot_request failed, rerrno: %d\n",
                        _raft->raft_get_pool_id(), _raft->raft_get_pg_id(), res);
                return false;
            }
        }
        return true;
    }

    void finish_del(int rc) override {
        if (_count)
            ++_num;
        if (!_rerrno && rc)
            _rerrno = rc;
        if (_num != _count && _num % SNAPSHOT_MAX_CONCURRENT != 0)
            return;
        const auto boundary = _raft->_core.snapshot_to_send(_node_id, _generation);
        if (_rerrno || !boundary || !_raft->owns_leader_completion(boundary->leader_term)) {
            handle_end();
            return;
        }
        if (_num < _count) {
            read_snapshot(this);
            return;
        }
        if (send_snapshot())
            delete this;
        else
            handle_end();
    }

    void finish(int ) override {}

    void add_object(const std::string &obj_name, const std::string &follower_data_hash){
        objects[obj_name] = object_info(obj_name, follower_data_hash);
    }

    bool set_object(const std::string& obj_name, char* buf){
        auto it = objects.find(obj_name);
        if (it == objects.end() || it->second.buf)
            return false;
        it->second.buf = buf;
        return true;
    }

    int _count;
    int _num;
    std::map<std::string, object_info> objects;
    int _rerrno;
    raft_server_t* _raft;
    raft_node_id_t _node_id;
    uint64_t _generation;
};

static void read_snapshot(read_ctx* rc){
    int num = std::min(rc->_count - rc->_num, SNAPSHOT_MAX_CONCURRENT);
    auto obr = rc->_raft->get_object_recovery();

    auto read_fn = [](void *arg, int rerrno){
        read_ctx *rc = (read_ctx *)arg;
        rc->complete(rerrno);
    };

    for(int i = 0; i < num; i++){
        if (obr->iter_is_end()) {
            rc->complete(-EINVAL);
            continue;
        }
        auto current_idx = obr->get_iter_idx();
        auto object_name = obr->get_iter_name(current_idx);
        char* buf = (char*)spdk_zmalloc(object_unit_size, 0x1000, NULL, SPDK_ENV_LCORE_ID_ANY, SPDK_MALLOC_DMA);
        if (!buf || !rc->set_object(object_name, buf)) {
            spdk_free(buf);
            obr->iter_next_name();
            rc->complete(buf ? -EINVAL : -ENOMEM);
            continue;
        }
        SPDK_DEBUGLOG(pg_group, "pg: %lu.%lu, read object %s size %u current_idx %lu\n", rc->_raft->raft_get_pool_id(),
                rc->_raft->raft_get_pg_id(), object_name.c_str(), object_unit_size, current_idx);
        if(current_idx == 0){
            obr->recovery_read_iter_first(read_fn, buf, rc);
        }else{
            obr->recovery_read_iter_next(read_fn, buf, rc);
        }
    }
}

int raft_server_t::raft_process_snapshot_check_reply(snapshot_check_response *rsp){
    SPDK_NOTICELOG("recvd snapshot_check_response in pg: %lu.%lu from node %d term: %ld current_term: %ld success: %d object num %d\n",
                   _pool_id, _pg_id, rsp->node_id(), rsp->term(), raft_get_current_term(), rsp->success(),
                   rsp->objects_size());
    const auto generation = snapshot_transfer_generation();
    if (!owns_snapshot_reply(rsp->node_id(), generation))
        return 1;

    auto node = raft_get_cfg_node(rsp->node_id());
    if(!node){
        SPDK_INFOLOG(pg_group, "not find node %d in cfg nodes\n", rsp->node_id());
        fail_snapshot_transfer(rsp->node_id(), generation);
        return 1;
    }

    auto handle_error = [this, target = rsp->node_id(), generation] {
        fail_snapshot_transfer(target, generation);
    };

    if (!raft_is_leader()){
        handle_error();
        return err::PG_NOT_LEADER;
    }

    if (raft_get_current_term() < rsp->term()){
        raft_set_current_term(rsp->term());
        raft_become_follower();
        raft_set_current_leader(-1);
        SPDK_ERRLOG("node %d change from leader to follow: node id %d term %ld\n",
                raft_get_nodeid(), node->raft_node_get_id(), rsp->term());
        handle_error();
        return err::PG_NOT_LEADER;
    }
    else if (raft_get_current_term() != rsp->term()){
        handle_error();
        return 1;
    }

    if(rsp->success() == raft_error::SNAPSHOT_WAIT_APPLY){
        push_task(raft_server_t::task_type::SNAP_CHECK_TASK, rsp->node_id());
        return 1;
    }

    if(rsp->success() != 1){
        handle_error();
        return 1;
    }

    node->raft_node_set_lease(rsp->lease());

    auto object_size = rsp->objects_size();
    read_ctx *rc = new read_ctx(object_size, this, rsp->node_id());
    for(int i = 0; i < object_size; i++){
        const object_check_info& object = rsp->objects(i);
        if(object.exist()){
            rc->add_object(object.obj_name(), object.data_hash());
        }else{
            rc->add_object(object.obj_name(), std::string(""));
        }
    }

    if (object_size == 0)
        rc->complete(0);
    else
        read_snapshot(rc);

    return 0;
}

int raft_server_t::raft_send_snapshot_check(std::shared_ptr<raft_node> node){
    assert(node);
    assert(!raft_is_self(node));

    const auto boundary = _core.snapshot_to_send(node->raft_node_get_id(), snapshot_transfer_generation());
    if (!boundary || !owns_leader_completion(boundary->leader_term))
        return err::PG_NOT_LEADER;

    auto obj_names = _obr->recovery_get_obj_names(_obr->get_iter_idx(), SNAPSHOT_MAX_CHUNK);
    SPDK_NOTICELOG("send snapshot_check_request to node %d pg %lu.%lu term %ld start obj_idx %lu obj num %lu\n",
                   node->raft_node_get_id(), _pool_id, _pg_id, raft_get_current_term(),
                   _obr->get_iter_idx(), obj_names.size());
    snapshot_check_request *ae = new snapshot_check_request();
    ae->set_node_id(raft_get_nodeid());
    ae->set_pool_id(_pool_id);
    ae->set_pg_id(_pg_id);
    ae->set_term(boundary->leader_term);
    for(auto &obj_name : obj_names){
        ae->add_object_names(obj_name);
    }
    return _client.send_snapshot_check(this, node->raft_node_get_id(), ae);
}

void raft_server_t::handle_snap_check_task(task_info& task){
    if (!owns_snapshot_reply(task.node_id, task.generation))
        return;
    auto node = raft_get_cfg_node(task.node_id);
    if (!raft_is_leader() || !node || raft_send_snapshot_check(node) != err::E_SUCCESS)
        fail_snapshot_transfer(task.node_id, task.generation);
}

int raft_server_t::raft_send_installsnapshot(installsnapshot_request *req, raft_node_id_t node_id) {
    SPDK_NOTICELOG(
      "send installsnapshot_request to node %d pg %lu.%lu term %ld last_idx %ld last_term %ld done %d object_size %d\n",
      node_id, _pool_id, _pg_id, req->term(), req->last_idx(), req->last_term(), req->done(), req->objects_size());
    return _client.send_install_snapshot(this, node_id, req);
}

int raft_server_t::_recovery_by_snapshot(std::shared_ptr<raft_node> node){
    // Snapshot recovery is asynchronous and _obr is the single recovery
    // context owned by this PG.  A follower can report the same lag more than
    // once while the first snapshot request is still in flight.  Starting a
    // second recovery here would overwrite _obr; the first completion could
    // then delete the second context (or the second completion could use a
    // freed context), which was observed as an OSD crash during JuiceFS
    // workloads.  Keep the original recovery in charge and let its callback
    // schedule the next step.
    if (_obr != nullptr) {
        SPDK_DEBUGLOG(
          pg_group,
          "pg: %lu.%lu, snapshot recovery already in progress, skip duplicate request to node %d\n",
          _pool_id,
          _pg_id,
          node ? node->raft_node_get_id() : -1);
        return 0;
    }

    raft_term_t snapshot_term{};
    const bool known = !_core.apply_pending() && _core.applied_index() > 0 &&
                       raft_get_entry_term(_core.applied_index(), snapshot_term);
    const auto transfer = _core.begin_snapshot_transfer(
      node->raft_node_get_id(), known ? std::optional{snapshot_term} : std::nullopt);
    if (!transfer) {
        node->raft_node_set_recovering(false);
        node->raft_set_suppress_heartbeats(false);
        return -EAGAIN;
    }

    node->raft_set_suppress_heartbeats(true);
    _obr = new object_recovery(_machine->get_object_store());
    _driver_work.begin();

    auto snap_fn = [this, node, transfer = *transfer](void*, int rc) {
        auto discard = [this, node](void*, int cleanup_rc) {
            if (cleanup_rc)
                SPDK_ERRLOG("pg %lu.%lu snapshot cleanup failed: %d\n", _pool_id, _pg_id, cleanup_rc);
            free_object_recovery();
            node->raft_set_suppress_heartbeats(false);
            node->raft_node_set_recovering(false);
            _driver_work.finish();
        };

        if (rc || !owns_leader_completion(transfer.boundary.leader_term) ||
            raft_get_cfg_node(node->raft_node_get_id()) != node ||
            !_core.snapshot_created(transfer.generation)) {
            if (rc)
                SPDK_WARNLOG("pg %lu.%lu could not create recovery snapshot at index %ld: %d\n",
                             _pool_id, _pg_id, transfer.boundary.index, rc);
            _recovery_delete(std::move(discard), nullptr);
            return;
        }

        _obr->iter_start();
        if (const int send_rc = raft_send_snapshot_check(node); send_rc != err::E_SUCCESS) {
            SPDK_WARNLOG("pg %lu.%lu could not start snapshot transfer to node %d: %d\n",
                         _pool_id, _pg_id, node->raft_node_get_id(), send_rc);
            _recovery_delete(std::move(discard), nullptr);
            return;
        }
        _driver_work.finish();
    };

    std::map<std::string, xattr_val_type> xattr;
    xattr["type"] = blob_type::object;
    xattr["pg"] = raft_get_pg_name();
    _obr->recovery_create(std::move(xattr), std::move(snap_fn), nullptr);
    return 0;
}
