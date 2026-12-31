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

#include "transport/rdma/connection_id.h"
#include "transport/rdma/cq.h"
#include "transport/rdma/memory_pool.h"
#include "transport/rdma/probe.h"
#include "transport/rdma/work_request_id.h"
#include "transport/rdma/socket.h"
#include "transport/rdma/native_payload_pool.h"
#include "transport/rdma/transport_data.h"
#include "transport/rpc/rpc_controller.h"
#include "transport/rdma/types.h"
#include "transport/rpc/rpc_channel.h"
#include "runtime/duration_map.h"
#include "runtime/fmt.h"
#include "runtime/utils.h"

#include "runtime/simple_poller.h"
#include "transport/address_lookup.h"

#include <deque>
#include <spdk/env.h>
#include <spdk/log.h>
#include <spdk/thread.h>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <google/protobuf/service.h>

#include <boost/property_tree/ptree.hpp>

#include <atomic>
#include <chrono>
#include <csignal>
#include <functional>
#include <optional>
#include <list>
#include <unordered_map>

#include <endian.h>

#define omnistore_rpc_client_key(k) "msg_client_"#k
#define conf_or_client(json_conf, opts, opts_key) conf_or_s(json_conf, omnistore_rpc_client_key(opts_key), opts, opts_key)
#define omnistore_rpc_client_printv(k, v, os) os << omnistore_rpc_client_key(k) << ": " << v << "\n"
#define omnistore_rpc_client_print_suf(k, v, suf, os) os << omnistore_rpc_client_key(k) << ": " << v << suf << "\n"
#define omnistore_rpc_client_print(k, o, os) omnistore_rpc_client_printv(k, o.k, os)

namespace msg {
namespace rdma {

class client : public std::enable_shared_from_this<client> {

public:

    struct options {
        size_t poll_cq_batch_size{128};
        size_t metadata_memory_pool_capacity{1024};
        size_t metadata_memory_pool_element_size{1024};
        size_t data_memory_pool_capacity{1024};
        size_t data_memory_pool_element_size{8192};
        size_t per_post_recv_num{512};
        std::chrono::system_clock::duration rpc_timeout{std::chrono::seconds{30}};
        int64_t rpc_batch_size{1024};
        std::unique_ptr<endpoint> ep{nullptr};
        size_t connect_max_retry{10};
        std::chrono::system_clock::duration retry_interval{std::chrono::seconds{0}};
        std::chrono::system_clock::duration shutdown_timeout{std::chrono::microseconds{0}};
        std::chrono::system_clock::duration slow_rpc_warn{std::chrono::seconds{1}};

        friend std::ostream& operator<<(std::ostream& os, const options& o) {
            os << "[client]\n";
            omnistore_rpc_client_print(poll_cq_batch_size, o, os);
            omnistore_rpc_client_print(metadata_memory_pool_capacity, o, os);
            omnistore_rpc_client_print(metadata_memory_pool_element_size, o, os);
            omnistore_rpc_client_print(data_memory_pool_capacity, o, os);
            omnistore_rpc_client_print(data_memory_pool_element_size, o, os);
            omnistore_rpc_client_print(per_post_recv_num, o, os);
            omnistore_rpc_client_print(rpc_batch_size, o, os);
            omnistore_rpc_client_print(connect_max_retry, o, os);

            auto rpc_timeout_interval = std::chrono::duration_cast<std::chrono::microseconds>(o.rpc_timeout).count();
            omnistore_rpc_client_print_suf(rpc_timeout_us, rpc_timeout_interval, "us", os);

            auto retry_us_count = std::chrono::duration_cast<std::chrono::microseconds>(o.retry_interval).count();
            omnistore_rpc_client_print_suf(connect_retry_interval_us, retry_us_count, "us", os);

            auto shutdown_us = std::chrono::duration_cast<std::chrono::microseconds>(o.shutdown_timeout).count();
            omnistore_rpc_client_print_suf(shutdown_timeout_us, shutdown_us, "us", os);

            auto slow_rpc_warn_us = std::chrono::duration_cast<std::chrono::microseconds>(o.slow_rpc_warn).count();
            omnistore_rpc_client_print_suf(slow_rpc_warn_us, slow_rpc_warn_us, "us", os);

            os << *(o.ep);

            return os;
        }
    };

    static std::shared_ptr<options> make_options(const boost::property_tree::ptree& conf) {
        auto opts = std::make_shared<options>();
        conf_or_client(conf, opts, poll_cq_batch_size);
        conf_or_client(conf, opts, metadata_memory_pool_capacity);
        conf_or_client(conf, opts, metadata_memory_pool_element_size);
        conf_or_client(conf, opts, data_memory_pool_capacity);
        conf_or_client(conf, opts, data_memory_pool_element_size);
        conf_or_client(conf, opts, per_post_recv_num);
        conf_or_client(conf, opts, rpc_batch_size);
        conf_or_client(conf, opts, connect_max_retry);

        if (conf.count("msg_client_rpc_timeout_us") != 0) {
            auto timeout_us = conf.get_child("msg_client_rpc_timeout_us").get_value<int64_t>();
            opts->rpc_timeout = std::chrono::microseconds{timeout_us};
        }

        if (conf.count("msg_client_connect_retry_interval_us") != 0) {
            auto connect_retry_interval_us = conf.get_child("msg_client_connect_retry_interval_us").get_value<int64_t>();
            opts->retry_interval = std::chrono::microseconds{connect_retry_interval_us};
        }

        if (conf.count("msg_client_shutdown_timeout_us") != 0) {
            auto shutdown_timeout_us = conf.get_child("msg_client_shutdown_timeout_us").get_value<int64_t>();
            opts->shutdown_timeout = std::chrono::microseconds{shutdown_timeout_us};
        }

        if (conf.count("msg_client_slow_rpc_warn_us") != 0) {
            auto slow_rpc_warn_us = conf.get_child("msg_client_slow_rpc_warn_us").get_value<int64_t>();
            opts->slow_rpc_warn = std::chrono::microseconds{slow_rpc_warn_us};
        }

        opts->ep = std::make_unique<endpoint>(conf);

        return opts;
    }

public:

    void handle_connection_shutdown(::rdma_cm_id* cm_id, connection_id conn_id, work_request_id::dispatch_id_type dis_id) {
        SPDK_INFOLOG(msg, "erase connection with id %lu\n", conn_id.value());
        _cm_records.erase(cm_id);
        _connections.erase(conn_id);
        _cqe_dispatch_map.erase(dis_id);
    }

    options* get_options() noexcept { return _opts.get(); }

public:

    class connection : public std::enable_shared_from_this<connection>, public msg::rpc_connection {

    public:

        struct rpc_request {
            using key_type = transport_data::correlation_index_type;

            key_type request_key{};
            const google::protobuf::MethodDescriptor* method{nullptr};
            google::protobuf::RpcController* ctrlr{nullptr};
            const google::protobuf::Message* request{nullptr};
            google::protobuf::Message* response{nullptr};
            google::protobuf::Closure* closure{nullptr};
            std::unique_ptr<char[]> meta{nullptr};
            std::unique_ptr<rpc_payload> bytes;
            size_t body_size{};
            size_t reserved_payload_blocks{0};
            std::unique_ptr<transport_data> request_data{nullptr};
            std::unique_ptr<transport_data> reply_data{nullptr};
            std::chrono::system_clock::time_point start_at{std::chrono::system_clock::now()};
        };

        enum class state {
            running,
            peer_terminate,
            bad_event,
            shutdown,
            termianted
        };

        struct control_operation {
            state change_state{state::running};
        };

    private:

        struct enqueue_request_context {
            std::shared_ptr<connection> channel;
            const google::protobuf::MethodDescriptor* method;
            google::protobuf::RpcController* controller;
            const google::protobuf::Message* request;
            google::protobuf::Message* response;
            google::protobuf::Closure* done;
        };

        struct external_send_context {
            std::function<void()> on_complete{};
        };

    public:

        connection() = delete;

        connection(
          const connection_id id,
          const work_request_id::connection_id_type dis_id,
          std::unique_ptr<socket> sock,
          std::shared_ptr<options> opts,
          std::shared_ptr<memory_pool<::ibv_send_wr>> meta_pool,
          std::shared_ptr<memory_pool<::ibv_send_wr>> data_pool,
          std::shared_ptr<std::list<std::weak_ptr<connection>>> busy_list,
          std::shared_ptr<std::list<std::weak_ptr<connection>>> busy_priority_list,
          std::shared_ptr<client> master,
          int sock_id, memory_backend backend)
          : _id{id}
          , _dispatch_id{dis_id}
          , _sock{std::move(sock)}
          , _opts{opts}
          , _meta_pool{meta_pool}
          , _data_pool{data_pool}
          , _recv_pool{nullptr}
          , _recv_ctx{nullptr}
          , _busy_list{busy_list}
          , _busy_priority_list{busy_priority_list}
          , _master{master}
          , _owner{master->get_thread()}
          , _sock_id{sock_id}
          , _memory_backend{backend} {}

        connection(const connection&) = delete;

        connection(connection&&) = delete;

        connection& operator=(const connection&) = delete;

        connection& operator=(connection&&) = delete;

        ~connection() noexcept = default;

    public:

        static void on_enqueue_request(void* arg) {
            std::unique_ptr<enqueue_request_context> ctx(static_cast<enqueue_request_context*>(arg));
            ctx->channel->CallMethod(ctx->method, ctx->controller, ctx->request, ctx->response, ctx->done);
        }

    private:

        bool is_reach_max_send_wr(const size_t send_count) noexcept {
            return _unsignaled_posted_wr + send_count >= _sock->max_slient_wr() - 1;
        }

        bool can_process_requests() const noexcept {
            return _state == state::running && !_resources_freed.load(std::memory_order_acquire);
        }

        void set_failed_msg(google::protobuf::RpcController* ctrlr, state failure_state) {
            switch (failure_state) {
            case state::peer_terminate:
                ctrlr->SetFailed("peer terminating");
                break;
            case state::bad_event:
                ctrlr->SetFailed("bad ib/cm event");
                break;
            case state::shutdown:
            default:
                ctrlr->SetFailed("connection terminated");
                break;
            }
        }

        void set_failed_msg(google::protobuf::RpcController* ctrlr) {
            set_failed_msg(ctrlr, _state);
        }

        void process_terminating_request(rpc_request* stack_ptr) {
            set_failed_msg(stack_ptr->ctrlr);
            _free_server_list.push_back(stack_ptr->request_key);
        }

        auto send_request(std::function<::ibv_send_wr*(bool)> make_wr, const size_t n_wrs) {
            ::ibv_send_wr* head_wr{nullptr};
            if (_opts->ep->qp_sig_all) {
                head_wr = make_wr(true);
            } else {
                _should_signal = is_reach_max_send_wr(n_wrs);

                head_wr = make_wr(_should_signal);
            }

            auto result = _sock->send(head_wr);
            if (!_opts->ep->qp_sig_all) {
                const auto posted = result ? socket::posted_prefix(head_wr, result->bad_wr, n_wrs) : n_wrs;
                if (posted && (head_wr->send_flags & IBV_SEND_SIGNALED)) {
                    _unsignaled_posted_wr = posted - 1;
                } else {
                    _unsignaled_posted_wr += posted;
                }
            }
            return result;
        }

        auto send_finish_request(const uint32_t req_key) {
            auto wr = std::make_unique<::ibv_send_wr>();
            std::memset(wr.get(), 0, sizeof(decltype(wr)::element_type));
            wr->opcode = IBV_WR_SEND_WITH_IMM;
            wr->imm_data = ::htobe32(req_key);
            _dispatch_id.inc_request_id();
            wr->wr_id = _dispatch_id.value();

            SPDK_INFOLOG(msg, "Post finish wr of request id %d\n", req_key);
            return send_request([this, wr = wr.get()] (bool should_signal) {
                if (should_signal) {
                    wr->send_flags |= IBV_SEND_SIGNALED;
                }
                return wr;
            }, 1);
        }

        auto send_metadata_request(transport_data* trans_data) {
            auto ret = send_request([this, trans_data] (bool should_signal) {
                return trans_data->make_send_request([this] () noexcept {
                    _dispatch_id.inc_request_id();
                    return _dispatch_id.value();
                }, should_signal);
            }, trans_data->meatdata_capacity());

            if (ret && !trans_data->mark_bad_send(ret->bad_wr)) {
                ret->err = std::error_code{EIO, std::system_category()};
            }

            return ret;
        }

        auto send_read_request(transport_data* trans_data) {
            auto ret = send_request([this, trans_data] (bool should_signal) {
                return trans_data->make_read_request([this] () noexcept {
                    _dispatch_id.inc_request_id();
                    return _dispatch_id.value();
                }, should_signal);
            }, trans_data->data_capacity());

            if (ret && !trans_data->mark_bad_read(ret->bad_wr)) {
                ret->err = std::error_code{EIO, std::system_category()};
            }

            return ret;
        }

        int process_request_once(std::unique_ptr<rpc_request>& req) {
            if (_state != state::running) { return -ENOLINK; }
            if (is_timeout(req.get())) {
                if (!req->request_data->has_partial_send()) return -EINVAL;
                fail_after_disconnect(*req, "timeout");
                return -EAGAIN;
            }

            if (!can_reserve_payload_blocks(*req)) {
                SPDK_DEBUGLOG(
                  msg,
                  "per-connection payload cap reached for request %d (inflight=%zu demand=%zu)\n",
                  req->request_key, _inflight_payload_blocks, req->request_data->payload_blocks_required());
                return -EAGAIN;
            }

            if (not req->request_data->is_ready(true)) {
                SPDK_DEBUGLOG(
                  msg,
                  "not enough chunks for request %d, which needs %ld bytes\n",
                  req->request_key, req->request_data->serilaized_size());
                return -EAGAIN;
            }
            note_payload_blocks_reserved(*req);

            SPDK_DEBUGLOG(
              msg,
              "request id is %d, request serialize size is %ld, request body size is %ld\n",
              req->request_key,
              req->request->ByteSizeLong() + request_meta_size,
              req->request->ByteSizeLong());

            auto meta = load_request_meta(req->meta.get());
            SPDK_DEBUGLOG(
              msg,
              "service_name_size: %d, service_name: %s, method_name_size: %d, method_name: %s\n",
              meta.service_name_size, meta.service_name,
              meta.method_name_size, meta.method_name);

            req->request_data->serialize_data(
              req->meta.get(),
              request_meta_size,
              req->request, req->bytes.get());
            auto* req_ptr = req.get();

            SPDK_INFOLOG(
              msg,
              "Send rpc request(id: %d, name: %s) with body size %ld, %s => %s\n",
              req_ptr->request_key,
              req_ptr->method->name().c_str(),
              req_ptr->request_data->serilaized_size(),
              _sock->local_address().c_str(),
              _sock->peer_address().c_str());

            auto err = send_metadata_request(req_ptr->request_data.get());
            if (err and err->err.value() == ENOMEM) {
                SPDK_NOTICELOG(
                  "Post the metadata of request %d return enomem, unsignaled_posted_wr: %d\n",
                  req_ptr->request_key, _unsignaled_posted_wr);
                return -EAGAIN;
            }

            if (err) {
                SPDK_ERRLOG(
                  "ERROR: Post send work request error '%s'\n",
                  err->err.message().c_str());
                fail_after_disconnect(*req, err->err.message());
                return -EAGAIN;
            }

            _unresponsed_requests.emplace(req_ptr->request_key, std::move(req));
            return 0;
        }

        bool is_priority_request(const google::protobuf::RpcController* controller) {
            const auto* rpc = dynamic_cast<const msg::rpc_controller*>(controller);
            return rpc && rpc->priority();
        }

        void enqueue_request(std::unique_ptr<rpc_request> req, bool priority_req) {
            const auto& queue = priority_req ? _priority_onflight_requests : _onflight_requests;
            if (queue.size() >= _opts->metadata_memory_pool_capacity) {
                msg::rpc_controller::fail_unsent(req->ctrlr, "RDMA request queue capacity exhausted");
                req->closure->Run();
                return;
            }
            OMNISTORE_DUR_MAP_EMPLACE_END(_enqueue_dur_map, req->request_key);
            req->request_data = std::make_unique<transport_data>(
              req->request_key,
              req->body_size + request_meta_size,
              _meta_pool, _data_pool);
            if (_sock->split_frame_enabled() && req->bytes && _master->_native_payload_pool &&
                req->method->full_name() == "osd.rpc_service_osd.process_native_chunk") {
                const auto size = req->request->ByteSizeLong();
                const auto key = _master->_native_payload_pool->remote_key(req->bytes->data.get(), req->bytes->size);
                if (key && size + request_meta_size <= UINT16_MAX &&
                    sizeof(split_frame) + request_meta_size + size <= _meta_pool->element_size()) {
                    auto metadata = load_request_meta(req->meta.get());
                    metadata.data_size = static_cast<uint32_t>(size);
                    store_request_meta(req->meta.get(), metadata);
                    req->request_data->set_split_source(std::move(*req->bytes), key);
                    req->bytes.reset();
                }
            }
            if (!req->request_data->fits_pool_capacity()) {
                msg::rpc_controller::fail_unsent(req->ctrlr, "RDMA request exceeds configured pool capacity");
                req->closure->Run();
                return;
            }
            if (priority_req) {
                if (_priority_onflight_requests.empty()) {
                    _busy_priority_list->push_back(shared_from_this());
                }
                _priority_onflight_requests.push_back(std::move(req));
            } else {
                if (_onflight_requests.empty()) {
                    _busy_list->push_back(shared_from_this());
                }
                _onflight_requests.push_back(std::move(req));
            }
        }

        bool can_reserve_payload_blocks(const rpc_request& req) const noexcept {
            if (req.reserved_payload_blocks || !req.request_data || !_data_pool) return true;
            return can_reserve_connection_payload_blocks(
                _inflight_payload_blocks,
                req.request_data->payload_blocks_required(),
                _data_pool->payload_block_count());
        }

        void note_payload_blocks_reserved(rpc_request& req) noexcept {
            if (req.reserved_payload_blocks || !req.request_data) return;
            const auto demand = req.request_data->payload_blocks_required();
            req.reserved_payload_blocks = demand;
            _inflight_payload_blocks += demand;
        }

        void release_request_data(rpc_request& req) noexcept {
            req.request_data.reset(nullptr);
            if (req.reserved_payload_blocks) {
                _inflight_payload_blocks = req.reserved_payload_blocks <= _inflight_payload_blocks
                    ? _inflight_payload_blocks - req.reserved_payload_blocks : 0;
                req.reserved_payload_blocks = 0;
            }
        }

        bool is_timeout(rpc_request* req) noexcept {
            return req->start_at + _opts->rpc_timeout < std::chrono::system_clock::now();
        }

        void fail_after_disconnect(rpc_request& request, const std::string& reason) {
            request.ctrlr->SetFailed(reason);
            if (_state == state::running && _ctrl_ops.empty()) {
                _ctrl_ops.push_back(std::make_unique<control_operation>(state::shutdown));
            }
        }

        void check_response_timeout() {
            if (_state != state::running || _unresponsed_requests.empty()) return;
            const auto now = std::chrono::system_clock::now();
            if (now < _next_timeout_check) return;
            _next_timeout_check = now + std::chrono::milliseconds(10);
            const auto oldest = now - _opts->rpc_timeout;
            for (const auto& [_, request] : _unresponsed_requests) {
                if (request->start_at < oldest) {
                    fail_after_disconnect(*request, "timeout");
                    return;
                }
            }
        }

    public:

        void per_post_recv() {
            _recv_ctx = _recv_pool->get_bulk(_opts->per_post_recv_num);
            for (size_t i{0}; i < _opts->per_post_recv_num - 1; ++i) {
                _dispatch_id.inc_request_id();
                _recv_ctx[i]->wr.wr_id = _dispatch_id.value();
                _recv_ctx[i]->wr.next = &(_recv_ctx[i + 1]->wr);
                _recv_ctx_map.emplace(_recv_ctx[i]->wr.wr_id, _recv_ctx[i]);
            }
            _dispatch_id.inc_request_id();
            _recv_ctx[_opts->per_post_recv_num - 1]->wr.wr_id = _dispatch_id.value();
            _recv_ctx[_opts->per_post_recv_num - 1]->wr.next = nullptr;
            _recv_ctx_map.emplace(
              _recv_ctx[_opts->per_post_recv_num - 1]->wr.wr_id,
              _recv_ctx[_opts->per_post_recv_num - 1]);

            auto err = _sock->receive(&(_recv_ctx[0]->wr));
            if (err) {
                SPDK_ERRLOG(
                  "ERROR: post %lu receive wrs error, '%s'\n",
                  _opts->per_post_recv_num,
                  err->message().c_str());
                _ctrl_ops.push_back(std::make_unique<control_operation>(state::shutdown));
            }
            rdma_probe.receive_wr_posted(_opts->per_post_recv_num);

            SPDK_DEBUGLOG(msg, "post %ld receive wrs\n", _opts->per_post_recv_num);
        }

        void generate_id(const connection_id::serial_type serial_no) {
            _id.update(_sock->guid(), serial_no);
        }

        int handle_poll() {
            if (_state == state::termianted) {
                return SPDK_POLLER_IDLE;
            }

            auto is_busy = process_control_op();
            auto is_shutdown = process_shutdown();
            if (is_shutdown) {
                return SPDK_POLLER_IDLE;
            }

            if (_onflight_rpc_task_size <= _opts->rpc_batch_size) {
                if (_busy_priority_list && not _busy_priority_list->empty()) {
                    auto it = _busy_priority_list->begin();
                    auto conn = it->lock();
                    if (!conn || !conn->can_process_requests()) {
                        SPDK_NOTICELOG("Got a priority RPC task on closed connection\n");
                        _busy_priority_list->pop_front();
                    } else {
                        is_busy |= conn->process_priority_rpc_request(it);
                    }
                }
                if (_resources_freed.load(std::memory_order_acquire) || _state == state::termianted) {
                    return SPDK_POLLER_IDLE;
                }

                if (_busy_list && not _busy_list->empty()) {
                    auto it = _busy_list->begin();
                    auto conn = it->lock();
                    if (!conn || !conn->can_process_requests()) {
                        SPDK_NOTICELOG("Got the rpc task on closed connection\n");
                        _busy_list->pop_front();
                    } else {
                        is_busy |= conn->process_rpc_request(it);
                    }
                }
                if (_resources_freed.load(std::memory_order_acquire) || _state == state::termianted) {
                    return SPDK_POLLER_IDLE;
                }
            }

            check_response_timeout();
            if (!_ctrl_ops.empty()) return SPDK_POLLER_BUSY;
            is_busy |= process_send_read_wr();
            is_busy |= process_read_complete();
            is_busy |= handle_cqe();
            is_busy |= process_free_server();

            return is_busy ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;
        }

        void start() {
            _recv_pool = std::make_unique<memory_pool<::ibv_recv_wr>>(
              _sock->pd(), OMNISTORE_FMT_1("crv_%1%", utils::random_string(5)),
              _opts->per_post_recv_num,
              _opts->metadata_memory_pool_element_size, 0, _sock_id, nullptr, _memory_backend);
            _recv_ctx = std::make_unique<memory_pool<::ibv_recv_wr>::net_context*[]>(
              _opts->per_post_recv_num);
        }

        void enqueue_request(std::unique_ptr<rpc_request> req) {
            auto is_pri_req = is_priority_request(req->ctrlr);
            enqueue_request(std::move(req), is_pri_req);
        }

        virtual void CallMethod(
          const google::protobuf::MethodDescriptor* m,
          google::protobuf::RpcController* ctrlr,
          const google::protobuf::Message* request,
          google::protobuf::Message* response,
          google::protobuf::Closure* c) override {
            if (_resources_freed.load(std::memory_order_acquire)) {
                msg::rpc_controller::fail_unsent(ctrlr, "connection terminated");
                c->Run();
                return;
            }
            if (_owner && _owner != spdk_get_thread()) {
                auto ctx = std::make_unique<enqueue_request_context>(enqueue_request_context{
                  shared_from_this(), m, ctrlr, request, response, c});
                const auto rc = spdk_thread_send_msg(_owner, on_enqueue_request, ctx.get());
                if (!rc) {
                    ctx.release();
                } else {
                    msg::rpc_controller::fail_unsent(ctrlr, "dispatch to RPC thread failed");
                    c->Run();
                }
                return;
            }
            if (_state != state::running) {
                msg::rpc_controller::fail_unsent(ctrlr, "connection is not running");
                c->Run();
                return;
            }

            auto& service_name = m->service()->name();
            if (service_name.size() > max_rpc_meta_string_size) {
                SPDK_ERRLOG(
                  "ERROR: RPC service name's length(%ld) is beyond the max size(%d)\n",
                  service_name.size(), max_rpc_meta_string_size);
                msg::rpc_controller::fail_unsent(ctrlr,
                  OMNISTORE_FMT_1("service name too long, should less than or equal to %1%", max_rpc_meta_string_size));
                c->Run();
                return;
            }

            auto& method_name = m->name();
            if (method_name.size() > max_rpc_meta_string_size) {
                SPDK_ERRLOG(
                  "ERROR: RPC method name's length(%ld) is beyond the max size(%d)\n",
                  method_name.size(), max_rpc_meta_string_size);
                msg::rpc_controller::fail_unsent(ctrlr,
                  OMNISTORE_FMT_1("method name is too long, should less than or equal to %1%", max_rpc_meta_string_size));
                c->Run();
                return;
            }

            auto bytes = msg::rpc_controller::take_request_bytes(ctrlr);
            const auto body_size = request->ByteSizeLong() + (bytes ? bytes->encoded_size() : 0);
            if (body_size > INT_MAX - request_meta_size) {
                msg::rpc_controller::fail_unsent(ctrlr, "rpc request is too large");
                c->Run();
                return;
            }
            auto req_key = _unresponsed_request_key_gen++;
            OMNISTORE_DUR_MAP_EMPLACE_START(_enqueue_dur_map, req_key);
            auto meta_holder = std::make_unique<char[]>(request_meta_size);
            auto meta = make_request_meta(
              service_name,
              method_name,
              static_cast<request_meta::data_size_type>(body_size));
            store_request_meta(meta_holder.get(), meta);

            SPDK_DEBUGLOG(
              msg,
              "service_name_size: %d, service_name: %s, method_name_size: %d, method_name: %s\n",
              meta.service_name_size, meta.service_name,
              meta.method_name_size, meta.method_name);

            auto req = std::make_unique<rpc_request>(
              req_key, m, ctrlr, request, response, c, std::move(meta_holder), std::move(bytes), body_size);

            SPDK_DEBUGLOG(
              msg,
              "transport data_size: %d, serialized_size: %ld, req_key: %d, service: %s, method: %s\n",
              meta.data_size, request->ByteSizeLong() + request_meta_size,
              req_key, service_name.c_str(), method_name.c_str());

            SPDK_INFOLOG(
              msg,
              "Enqueued rpc task(%s::%s) %d\n",
              meta.service_name,
              meta.method_name,
              req->request_key);

            enqueue_request(std::move(req));
        }

        bool process_rpc_request(std::list<std::weak_ptr<connection>>::iterator busy_it) {
            auto keep_alive = shared_from_this();
            auto busy_list = _busy_list;
            if (!can_process_requests() || _onflight_requests.empty()) {
                if (busy_list) {
                    busy_list->erase(busy_it);
                }
                return false;
            }

            auto it = _onflight_requests.begin();
            auto* task_ptr = it->get();
            OMNISTORE_DUR_MAP_EMPLACE_START(_proc_rpc_map, task_ptr->request_key);
            auto rc = process_request_once(*it);

            if (rc == -EAGAIN) {
                if (busy_list) {
                    busy_list->splice(busy_list->end(), *busy_list, busy_it);
                }
                return false;
            }

            ++_onflight_rpc_task_size;
            SPDK_DEBUGLOG(
              msg,
              "_onflight_rpc_task_size: %ld, rpc queue depth: %ld, rc is %d\n",
              _onflight_rpc_task_size,
              _priority_onflight_requests.size() + _onflight_requests.size(), rc);

            std::unique_ptr<rpc_request> failed_task{};
            if (rc != 0) {
                failed_task = std::move(*it);
                release_request_data(*failed_task);
                if (rc == -EINVAL) {
                    SPDK_ERRLOG(
                      "ERROR: Timeout occurred of rpc request key %d\n",
                      failed_task->request_key);
                    failed_task->ctrlr->SetFailed("timeout");
                } else if (rc == -ENOLINK) {
                    process_terminating_request(failed_task.get());
                } else {
                    SPDK_ERRLOG("ERROR: Sending rpc request failed, rc is %d\n", rc);
                    failed_task->ctrlr->SetFailed(OMNISTORE_FMT_1("error, rc %1%", rc));
                }
            }

            OMNISTORE_DUR_MAP_EMPLACE_END_LAST(_proc_rpc_map);
            _onflight_requests.erase(it);
            if (busy_list) {
                if (failed_task || _onflight_requests.empty() || !can_process_requests()) {
                    busy_list->erase(busy_it);
                } else {
                    busy_list->splice(busy_list->end(), *busy_list, busy_it);
                }
            }
            if (failed_task) {
                failed_task->closure->Run();
                if (busy_list && can_process_requests() && !_onflight_requests.empty()) {
                    busy_list->push_back(keep_alive);
                }
            }
            return true;
        }

        bool process_priority_rpc_request(std::list<std::weak_ptr<connection>>::iterator busy_it) {
            auto keep_alive = shared_from_this();
            auto busy_priority_list = _busy_priority_list;
            if (!can_process_requests() || _priority_onflight_requests.empty()) {
                if (busy_priority_list) {
                    busy_priority_list->erase(busy_it);
                }
                return false;
            }

            SPDK_DEBUGLOG(
              msg,
              "process %ld priority RPC calls\n",
              _priority_onflight_requests.size());

            bool progressed = false;
            bool requeue = false;
            std::deque<std::unique_ptr<rpc_request>> failed_tasks{};
            while (can_process_requests() && !_priority_onflight_requests.empty()) {
                auto it = _priority_onflight_requests.begin();
                const int rc = process_request_once(*it);
                if (rc == -EAGAIN) {
                    requeue = true;
                    break;
                }

                ++_onflight_rpc_task_size;
                SPDK_DEBUGLOG(
                  msg,
                  "_onflight_rpc_task_size: %ld, rpc queue depth: %ld\n",
                  _onflight_rpc_task_size,
                  _priority_onflight_requests.size() + _onflight_requests.size());

                progressed = true;
                auto task = std::move(*it);
                _priority_onflight_requests.erase(it);
                if (rc != 0) {
                    release_request_data(*task);
                    if (rc == -EINVAL) {
                        task->ctrlr->SetFailed("timeout");
                    } else if (rc == -ENOLINK) {
                        process_terminating_request(task.get());
                    } else {
                        SPDK_ERRLOG("ERROR: Sending rpc request failed, rc is %d\n", rc);
                        task->ctrlr->SetFailed(OMNISTORE_FMT_1("error, rc %1%", rc));
                    }
                    failed_tasks.push_back(std::move(task));
                }
            }

            if (busy_priority_list) {
                if (requeue && can_process_requests() && !_priority_onflight_requests.empty()) {
                    busy_priority_list->splice(busy_priority_list->end(), *busy_priority_list, busy_it);
                } else {
                    busy_priority_list->erase(busy_it);
                }
            }
            for (auto& task : failed_tasks) {
                task->closure->Run();
            }
            return progressed;
        }

        bool process_free_server() {
            if (_free_server_list.empty()) {
                return false;
            }

            if (_state != state::running) {
                return false;
            }

            auto head = _free_server_list.front();
            auto err = send_finish_request(head);
            if (err) {
                if (err->err.value() == ENOMEM) {
                    SPDK_NOTICELOG(
                      "Post free wr of request %u return enomem, unsignaled_posted_wr: %d\n",
                      head, _unsignaled_posted_wr);
                    return false;
                }

                SPDK_ERRLOG(
                  "ERROR: Post send work request error '%s'\n",
                  err->err.message().c_str());
                _ctrl_ops.push_back(std::make_unique<control_operation>(state::shutdown));
            }

            _free_server_list.pop_front();
            return true;
        }

        bool process_send_read_wr() {
            if (_send_read_requests.empty()) {
                return false;
            }

            auto& req = _send_read_requests.front();
            if (is_timeout(req.get())) {
                fail_after_disconnect(*req, "timeout");
                return true;
            }
            if (!req->reply_data->is_ready()) {
                _send_read_requests.splice(_send_read_requests.end(), _send_read_requests,
                                           _send_read_requests.begin());
                return false;
            }
            auto err = send_read_request(req->reply_data.get());
            if (err) {
                if (err->err.value() == ENOMEM) {
                    SPDK_NOTICELOG(
                      "enomem for post read wr of request %d, on_flight_send_wr: %d\n",
                      req->request_key, _unsignaled_posted_wr);
                    return true;
                }

                SPDK_ERRLOG(
                  "ERROR: Post send work request error '%s'\n",
                  err->err.message().c_str());
                fail_after_disconnect(*req, err->err.message());
                return true;
            }

            SPDK_DEBUGLOG(
              msg,
              "request key of %d start rdma reading, _wait_read_requests addr is %p\n",
              req->request_key,
              &_wait_read_requests);
            if (req->reply_data->is_split_destination())
                _split_reads.push_back(req->reply_data.get());
            _wait_read_requests.push_back(std::move(req));
            _send_read_requests.pop_front();

            return true;
        }

        bool process_read_complete() {
            if (_wait_read_requests.empty()) {
                return false;
            }

            bool is_parsed{false};
            auto* stack_ptr = _wait_read_requests.begin()->get();
            if (is_timeout(stack_ptr)) {
                SPDK_ERRLOG(
                  "Timeout occurred on rpc request of request key %d\n",
                  stack_ptr->request_key);
                fail_after_disconnect(*stack_ptr, "timeout");
                return true;
            }

            if (not stack_ptr->reply_data->is_rdma_read_complete()) {
                _wait_read_requests.splice(_wait_read_requests.end(), _wait_read_requests, _wait_read_requests.begin());
                return false;
            }

            SPDK_INFOLOG(
              msg,
              "Read the response body of request %d\n",
              stack_ptr->request_key);

            SPDK_DEBUGLOG(msg, "_onflight_rpc_task_size: %ld\n", _onflight_rpc_task_size);
            is_parsed = stack_ptr->reply_data->unserialize_data(stack_ptr->response, reply_meta_size,
                dynamic_cast<msg::rpc_controller*>(stack_ptr->ctrlr));
            if (not is_parsed) {
                SPDK_ERRLOG(
                  "ERROR: Unserialize the response body of request key %d failed\n",
                  stack_ptr->request_key);
                stack_ptr->ctrlr->SetFailed("unserialize error");
            }

            const auto key = stack_ptr->request_key;
            const auto rpc_dur = std::chrono::system_clock::now() - stack_ptr->start_at;
            auto* done = stack_ptr->closure;
            _free_server_list.push_back(key);
            --_onflight_rpc_task_size;
            _wait_read_requests.pop_front();

            if (rpc_dur >= _opts->slow_rpc_warn) {
                SPDK_WARNLOG(
                  "slow rpc detected, request id %d, rpc duration %ldms\n",
                  key, rpc_dur.count() / 1000 / 1000);
            }
            done->Run();

            return true;
        }

        bool handle_cqe() {
            if (cqe_list.empty()) {
                return false;
            }

            const auto completion = cqe_list.front();
            const auto* cqe = &completion;
            cqe_list.pop_front();

            auto send_it = _external_send_ctx.find(cqe->wr_id);
            if (send_it != _external_send_ctx.end()) {
                auto cb = std::move(send_it->second.on_complete);
                _external_send_ctx.erase(send_it);
                if (cb) {
                    cb();
                }
                return true;
            }

            switch (cqe->opcode) {
            case ::IBV_WC_SEND: {
                break;
            }
            case ::IBV_WC_RDMA_READ:
                if (!_split_reads.empty() && _split_reads.front()->split_read_wr_id() == cqe->wr_id) {
                    _split_reads.front()->complete_split_read();
                    _split_reads.pop_front();
                }
                break;
            case ::IBV_WC_RECV: {
                SPDK_DEBUGLOG(msg, "handle cqe of wr id '%ld'\n", cqe->wr_id);
                auto it = _recv_ctx_map.find(cqe->wr_id);
                if (it == _recv_ctx_map.end()) {
                    SPDK_ERRLOG("ERROR: Cant find the receive context of wr id '%ld'\n", cqe->wr_id);
                    return true;
                }

                auto* recv_ctx = it->second;
                if (cqe->byte_len > recv_ctx->sge.length) {
                    request_shutdown(state::bad_event);
                    return true;
                }
                const std::span<const char> received{recv_ctx->data, cqe->byte_len};
                const auto split = split_frame::identifies(received);
                const auto frame = split && _sock->split_frame_enabled() ? split_frame::decode(received) : std::nullopt;
                if (split && !frame) {
                    request_shutdown(state::bad_event);
                    return true;
                }
                auto req_key = frame ? frame->correlation : transport_data::read_correlation_index(recv_ctx);
                auto req_it = _unresponsed_requests.find(req_key);
                if (req_it == _unresponsed_requests.end()) {
                    SPDK_ERRLOG("ERROR: Cant find the request stack of key '%d'\n", req_key);
                    _ctrl_ops.push_back(std::make_unique<control_operation>(state::shutdown));
                    return true;
                }

                if (is_timeout(req_it->second.get())) {
                    SPDK_ERRLOG(
                      "Timeout occurred on rpc request of request key %d\n",
                      req_it->second->request_key);
                    fail_after_disconnect(*req_it->second, "timeout");
                    return true;
                }

                release_request_data(*req_it->second);
                auto reply_m = frame ? status::success : transport_data::read_reply_meta(it->second);
                SPDK_INFOLOG(
                  msg,
                  "Received reply of request %d, status is %s\n",
                  req_it->second->request_key,
                  string_status(reply_m));

                SPDK_DEBUGLOG(
                  msg,
                  "received reply of request %d, status is %s, elapsed: %ldus\n",
                  req_it->second->request_key,
                  string_status(reply_m),
                  (std::chrono::system_clock::now() - req_it->second->start_at).count() / 1000);

                switch (reply_m) {
                case status::no_content: {
                    req_it->second->closure->Run();
                    _free_server_list.push_back(req_it->second->request_key);

                    --_onflight_rpc_task_size;
                    SPDK_DEBUGLOG(msg, "_onflight_rpc_task_size: %ld\n", _onflight_rpc_task_size);
                    _unresponsed_requests.erase(req_it);
                    break;
                }
                case status::terminating: {
                    req_it->second->ctrlr->SetFailed("server terminating");
                    _ctrl_ops.push_back(std::make_unique<control_operation>(state::peer_terminate));
                    req_it->second->closure->Run();
                    --_onflight_rpc_task_size;
                    _unresponsed_requests.erase(req_it);
                    break;
                }
                case status::success: {
                    auto* response = req_it->second->response;
                    bool is_parsed{false};
                    if (frame) {
                        if (req_it->second->reply_data) {
                            fail_after_disconnect(*req_it->second, "duplicate split RDMA response metadata");
                            return true;
                        }
                        auto data = std::make_unique<transport_data>(_data_pool);
                        data->set_split_destination(*frame, received.subspan(sizeof(split_frame)));
                        auto* controller = dynamic_cast<msg::rpc_controller*>(req_it->second->ctrlr);
                        if (controller && controller->accepts_external_response() && _master->_native_payload_pool) {
                            auto& pool = *_master->_native_payload_pool;
                            if (auto slot = pool.acquire(frame->payload_size, false, controller->shared_response_slot()))
                                data->set_native_read_destination(std::move(slot), pool.local_key());
                            else if (controller->shared_response_slot())
                                controller->mark_response_slot_unavailable();
                        }
                        if (!data->fits_pool_capacity()) {
                            fail_after_disconnect(*req_it->second, "split RDMA response exceeds pool capacity");
                            return true;
                        }
                        req_it->second->reply_data = std::move(data);
                        _send_read_requests.push_back(std::move(req_it->second));
                        _unresponsed_requests.erase(req_it);
                        break;
                    }
                    if (transport_data::is_inlined(it->second)) {
                        auto* inlined_data = transport_data::read_inlined_content(it->second);
                        auto unserialize_size = transport_data::read_inlined_content_length(it->second);
                        SPDK_DEBUGLOG(msg, "unserilaize inlined reply, size is %d\n", unserialize_size);
                        is_parsed = response->ParseFromArray(
                          inlined_data + reply_meta_size,
                          transport_data::read_inlined_content_length(it->second));
                    } else {
                        if (not req_it->second->reply_data) {
                            req_it->second->reply_data = std::make_unique<transport_data>(_data_pool);
                        }

                        req_it->second->reply_data->from_net_context(it->second);
                        if (not req_it->second->reply_data->is_metadata_complete()) {
                            SPDK_DEBUGLOG(
                              msg,
                              "request key %d, metadata is not complete\n",
                              req_it->second->request_key);
                            break;
                        }

                        if (!req_it->second->reply_data->fits_pool_capacity()) {
                            fail_after_disconnect(*req_it->second, "RDMA reply exceeds configured pool capacity");
                            break;
                        }

                        _send_read_requests.push_back(std::move(req_it->second));
                        _unresponsed_requests.erase(req_it);

                        break;
                    }

                    --_onflight_rpc_task_size;
                    SPDK_DEBUGLOG(msg, "_onflight_rpc_task_size: %ld\n", _onflight_rpc_task_size);
                    if (not is_parsed) {
                        SPDK_ERRLOG(
                          "ERROR: Parse response body failed of request %d\n",
                          req_it->second->request_key);

                        req_it->second->ctrlr->SetFailed("unserialize failed");
                        req_it->second->closure->Run();
                        _free_server_list.push_back(req_it->second->request_key);
                        _unresponsed_requests.erase(req_it);
                        break;
                    }

                    SPDK_INFOLOG(
                      msg,
                      "Read the inlined response body of request %d\n",
                      req_it->second->request_key);
                    req_it->second->closure->Run();
                    _free_server_list.push_back(req_it->second->request_key);
                    _unresponsed_requests.erase(req_it);
                    break;
                }
                default: {
                    SPDK_ERRLOG(
                      "ERROR: RPC call failed of request %d with reply status %s\n",
                      req_it->second->request_key,
                      string_status(reply_m));
                    auto kind = rpc_controller::failure_kind::unknown;
                    if (reply_m == status::method_not_found || reply_m == status::service_not_found)
                        kind = rpc_controller::failure_kind::unsupported;
                    else if (reply_m == status::bad_request_body)
                        kind = rpc_controller::failure_kind::rejected;
                    rpc_controller::fail(req_it->second->ctrlr, kind,
                        OMNISTORE_FMT_1("rpc call failed with reply status %1%", string_status(reply_m)));
                    --_onflight_rpc_task_size;
                    req_it->second->closure->Run();
                    _free_server_list.push_back(req_it->second->request_key);
                    _unresponsed_requests.erase(req_it);
                    break;
                }
                }

                _recv_ctx_map.erase(it);
                _dispatch_id.inc_request_id();
                auto& wr = recv_ctx->wr;
                wr.wr_id = _dispatch_id.value();
                wr.next = nullptr;
                auto [entry, inserted] = _recv_ctx_map.emplace(wr.wr_id, recv_ctx);
                if (!inserted) {
                    SPDK_ERRLOG("Duplicate receive work request id '%lu'\n", wr.wr_id);
                    request_shutdown(state::bad_event);
                    return true;
                }
                if (auto err = _sock->receive(&wr)) {
                    _recv_ctx_map.erase(entry);
                    SPDK_ERRLOG("Failed to repost receive work request: %s\n", err->message().c_str());
                    request_shutdown(state::bad_event);
                    return true;
                }
                rdma_probe.receive_wr_posted();
            }
            case ::IBV_WC_RDMA_WRITE:
            default:
                break;
            }

            return true;
        }

        bool process_control_op() {
            if (_ctrl_ops.empty()) {
                return false;
            }

            auto op = std::move(_ctrl_ops.front());
            _ctrl_ops.pop_front();

            switch (_state) {
            case state::termianted:
                return false;
            case state::running:
                _state = op->change_state;
                break;
            default:
                _state = op->change_state;
                return true;
            }

            switch (_state) {
            case state::bad_event:
            case state::peer_terminate:
            case state::shutdown: {
                auto* opts = _master->get_options();
                _shutdown_timeout = std::chrono::system_clock::now() + _opts->shutdown_timeout;
                break;
            }
            default:
                break;
            }

            return true;
        }

        bool process_shutdown() {
            if (_state == state::running or _state == state::termianted) {
                return false;
            }

            if (_shutdown_timeout < std::chrono::system_clock::now() or shutdown_drained()) {
                auto keep_alive = shared_from_this();
                auto master = _master;
                auto* cm_id = _sock ? _sock->id() : nullptr;
                auto conn_id = _id;
                auto dispatch_id = _dispatch_id.dispatch_id();
                if (_shutdown_timeout < std::chrono::system_clock::now() &&
                    !shutdown_drained()) {
                    SPDK_WARNLOG(
                      "shutdown timeout with pending state: conn id %lu, dispatch id %lu, onflight=%lu priority_onflight=%lu wait_read=%lu send_read=%lu unresponsed=%lu external_send=%lu cqes=%lu unsignaled_posted_wr=%d\n",
                      conn_id.value(),
                      dispatch_id,
                      _onflight_requests.size(),
                      _priority_onflight_requests.size(),
                      _wait_read_requests.size(),
                      _send_read_requests.size(),
                      _unresponsed_requests.size(),
                      _external_send_ctx.size(),
                      cqe_list.size(),
                      _unsignaled_posted_wr);
                }
                free_resources();
                _state = state::termianted;
                if (master && cm_id) {
                    master->handle_connection_shutdown(cm_id, conn_id, dispatch_id);
                }
                return true;
            }

            return false;
        }

        void free_resources() {
            if (_resources_freed.exchange(true, std::memory_order_acq_rel)) return;
            const auto failure_state = _state;
            _state = state::termianted;

            // Destroy the QP before returning registered blocks or running callbacks.
            if (_sock) _sock->close();

            for (auto& task : _onflight_requests) {
                if (!task->ctrlr->Failed()) set_failed_msg(task->ctrlr, failure_state);
                task->closure->Run();
            }
            _onflight_requests.clear();

            for (auto& task : _priority_onflight_requests) {
                if (!task->ctrlr->Failed()) set_failed_msg(task->ctrlr, failure_state);
                task->closure->Run();
            }
            _priority_onflight_requests.clear();

            _split_reads.clear();
            for (auto& task : _wait_read_requests) {
                if (!task->ctrlr->Failed()) set_failed_msg(task->ctrlr, failure_state);
                task->closure->Run();
            }
            _wait_read_requests.clear();

            for (auto& task : _send_read_requests) {
                if (!task->ctrlr->Failed()) set_failed_msg(task->ctrlr, failure_state);
                task->closure->Run();
            }
            _send_read_requests.clear();

            for (auto& task_pair : _unresponsed_requests) {
                if (!task_pair.second->ctrlr->Failed()) set_failed_msg(task_pair.second->ctrlr, failure_state);
                task_pair.second->closure->Run();
            }
            _unresponsed_requests.clear();
            _inflight_payload_blocks = 0;

            if (_recv_ctx and _recv_pool) {
                _recv_pool->put_bulk(std::move(_recv_ctx), _opts->per_post_recv_num);
            }
            if (_recv_pool) {
                _recv_pool->close();
                _recv_pool.reset();
            }

            _recv_ctx_map.clear();
            _free_server_list.clear();
            _ctrl_ops.clear();
            _external_send_ctx.clear();
            cqe_list.clear();

            _sock.reset();
            _busy_list.reset();
            _busy_priority_list.reset();
            _master.reset();
            _meta_pool.reset();
            _data_pool.reset();
            _opts.reset();
        }

    public:

        void request_shutdown(state shutdown_state = state::shutdown) {
            OMNISTORE_DUR_MAP_PRINT(_enqueue_dur_map);
            OMNISTORE_DUR_MAP_PRINT(_proc_rpc_map);
            _ctrl_ops.push_back(std::make_unique<control_operation>(shutdown_state));
        }

    public:

        socket& fd() noexcept {
            return *_sock;
        }

        auto post_send_wr(::ibv_send_wr* wr, const size_t n_wrs = 1) {
            return send_request([wr] (bool should_signal) {
                if (should_signal) {
                    wr->send_flags |= IBV_SEND_SIGNALED;
                }
                return wr;
            }, n_wrs);
        }

        auto post_external_send_wr(::ibv_send_wr* wr, std::function<void()> on_complete) {
            _dispatch_id.inc_request_id();
            wr->wr_id = _dispatch_id.value();
            wr->send_flags |= IBV_SEND_SIGNALED;
            _external_send_ctx.emplace(
              wr->wr_id,
              external_send_context{.on_complete = std::move(on_complete)});
            auto ret = _sock->send(wr);
            if (ret) {
                _external_send_ctx.erase(wr->wr_id);
            }

            return ret;
        }

        connection_id id() noexcept {
            return _id;
        }

        auto dispatch_id() noexcept {
            return _dispatch_id.dispatch_id();
        }

        bool is_terminated() const noexcept override {
            return _state == state::termianted;
        }

        void shutdown_now() {
            free_resources();
            _state = state::termianted;
        }

        bool task_queue_empty() {
            return _unresponsed_requests.empty() and _wait_read_requests.empty();
        }

        bool shutdown_drained() const {
            return _onflight_requests.empty()
                && _priority_onflight_requests.empty()
                && _wait_read_requests.empty()
                && _send_read_requests.empty()
                && _unresponsed_requests.empty()
                && _external_send_ctx.empty()
                && cqe_list.empty();
        }

    private:

        state _state{state::running};
        connection_id _id{};
        work_request_id _dispatch_id;
        std::unique_ptr<socket> _sock{nullptr};
        std::shared_ptr<options> _opts{nullptr};

        std::shared_ptr<memory_pool<::ibv_send_wr>> _meta_pool{nullptr};
        std::shared_ptr<memory_pool<::ibv_send_wr>> _data_pool{nullptr};
        std::unique_ptr<memory_pool<::ibv_recv_wr>> _recv_pool{nullptr};
        std::unique_ptr<memory_pool<::ibv_recv_wr>::net_context*[]> _recv_ctx{nullptr};
        std::unordered_map<work_request_id::value_type, memory_pool<::ibv_recv_wr>::net_context*> _recv_ctx_map{};

        rpc_request::key_type _unresponsed_request_key_gen{1};
        std::list<std::unique_ptr<rpc_request>> _onflight_requests{};
        std::list<std::unique_ptr<rpc_request>> _priority_onflight_requests{};
        std::list<rpc_request::key_type> _free_server_list{};
        std::unordered_map<rpc_request::key_type, std::unique_ptr<rpc_request>> _unresponsed_requests{};
        std::list<std::unique_ptr<rpc_request>> _send_read_requests{};
        std::deque<transport_data*> _split_reads;
        std::list<std::unique_ptr<rpc_request>> _wait_read_requests{};
        std::list<std::unique_ptr<control_operation>> _ctrl_ops{};

        std::shared_ptr<std::list<std::weak_ptr<connection>>> _busy_list{};
        std::shared_ptr<std::list<std::weak_ptr<connection>>> _busy_priority_list{};
        std::shared_ptr<client> _master{};
        spdk_thread* const _owner;

        bool _should_signal{false};
        int32_t _unsignaled_posted_wr{0};
        int64_t _onflight_rpc_task_size{0};
        size_t _inflight_payload_blocks{0};
        int _sock_id{SPDK_ENV_SOCKET_ID_ANY};
        memory_backend _memory_backend;
        std::chrono::system_clock::time_point _shutdown_timeout{};
        std::unordered_map<uint64_t, external_send_context> _external_send_ctx{};
        std::atomic_bool _resources_freed{false};
        std::chrono::system_clock::time_point _next_timeout_check{};

        OMNISTORE_DUR_MAP_CREATE(rpc_request::key_type, _enqueue_dur_map, "enqueue_request");
        OMNISTORE_DUR_MAP_CREATE(rpc_request::key_type, _proc_rpc_map, "process_rpc_request");

    public:

        probe rdma_probe{};
        std::deque<::ibv_wc> cqe_list{};
    };

private:

    struct start_context {
        client* this_client{nullptr};
        std::optional<std::function<void()>> on_start_cb{std::nullopt};
    };

    struct stop_context {
        client* this_client{nullptr};
        std::optional<std::function<void()>> on_stop_cb{std::nullopt};
    };

    struct emplace_connection_context {
        client* this_client{nullptr};
        std::string addr{};
        uint16_t port{};
        std::function<void(bool, std::shared_ptr<connection>)> cb{};
    };

    struct remove_connection_context {
        std::function<void(bool)> cb{};
        std::shared_ptr<connection> conn;
    };

    enum class connect_state {
        wait_address_resolved = 1,
        wait_route_resolved,
        wait_connect_established,
        connect_failed
    };

    struct reconnect_context {
        std::chrono::system_clock::time_point connect_fail_at{std::chrono::system_clock::now()};
        size_t retry_times{0};
    };

    struct pending_resolution {
        std::unique_ptr<emplace_connection_context> request;
        std::shared_ptr<address_lookup> lookup;
        std::chrono::steady_clock::time_point deadline;
    };

    struct connect_task {
        std::shared_ptr<connection> conn{};
        std::function<void(bool, std::shared_ptr<connection>)> cb{};
        connect_state conn_state{connect_state::wait_address_resolved};
        std::unique_ptr<reconnect_context> retry_ctx{nullptr};
    };

public:

    client() = delete;

    // Thread is passed by caller and must be released by caller
    client(std::string name, ::spdk_thread* thread, std::shared_ptr<options> opts,
           int sock_id = SPDK_ENV_SOCKET_ID_ANY,
           std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool = {},
           unsigned native_slots = native_payload_pool::slot_count)
      : _opts{opts}
      , _dev{std::make_shared<device>()}
      , _pd{std::make_unique<protection_domain>(_dev, _opts->ep->device_name)}
      , _cq{std::make_shared<completion_queue>(_opts->ep->cq_num_entries, *_pd)}
      , _wcs{std::make_unique<::ibv_wc[]>(_opts->poll_cq_batch_size)}
      , _thread{thread}
      , _rdma_client_io_poller{_thread}
      , _rdma_client_drain_poller{_thread}
      , _sock_id{sock_id}
      , _memory_backend{thread ? memory_backend::spdk_dma : memory_backend::registered_heap}
      , _meta_pool{std::make_shared<memory_pool<::ibv_send_wr>>(
        _pd->value(), OMNISTORE_FMT_1("%1%_m", name),
        _opts->metadata_memory_pool_capacity,
        _opts->metadata_memory_pool_element_size, 0, _sock_id, nullptr, _memory_backend)}
      , _data_pool{std::make_shared<memory_pool<::ibv_send_wr>>(
        _pd->value(), OMNISTORE_FMT_1("%1%_d", name),
        _opts->data_memory_pool_capacity,
        _opts->data_memory_pool_element_size, 0, _sock_id, std::move(payload_pool), _memory_backend)} {
        if (!thread) _native_payload_pool = native_payload_pool::create(_pd->value(), native_slots);
    }

    std::shared_ptr<native_payload_pool> native_payloads() const noexcept { return _native_payload_pool; }

    client(const client&) = delete;

    client(client&&) = delete;

    client& operator=(const client&) = delete;

    client& operator=(client&&) = delete;

    ~client() noexcept = default;

private:

    /*
     * =======================================================================
     * private methods
     * =======================================================================
     */

    bool all_connection_termianted() {
        return std::all_of(_connections.begin(), _connections.end(), [] (auto& conn) {
            return conn.second->is_terminated();
        });
    }

    void free_resources() {
        if (_resources_freed) {
            return;
        }
        _resources_freed = true;
        _rdma_client_io_poller.unregister_poller();
        _rdma_client_drain_poller.unregister_poller();
        SPDK_INFOLOG(msg, "RDMA client I/O and drain pollers unregistered\n");

        for (auto& [_, conn] : _connections) {
            if (conn) {
                conn->shutdown_now();
            }
        }
        for (auto& [_, task] : _connect_tasks) {
            if (task and task->conn) {
                task->conn->shutdown_now();
            }
        }

        _poll_connections.clear();
        _connections.clear();
        _cm_records.clear();
        _cqe_dispatch_map.clear();
        _connect_tasks.clear();
        _busy_connections->clear();
        _busy_priority_connections->clear();

        if (_meta_pool) {
            _meta_pool->close();
            _meta_pool.reset();
        }
        if (_data_pool) {
            _data_pool->close();
            _data_pool.reset();
        }
        if (_native_payload_pool) _native_payload_pool->deregister();
        _wcs.reset();
        _cq.reset();
        _pd.reset();
        _dev.reset();
        _opts.reset();
        _channel.close();

        if (_stop_ctx and _stop_ctx->on_stop_cb) {
            try {
                (_stop_ctx->on_stop_cb.value())();
            } catch (const std::exception& e) {
                SPDK_ERRLOG("Caught exception when executing callback on stopping rpc client: %s\n", e.what());
            }
        }
    }

public:

    /*
     * =======================================================================
     * spdk callbacks
     * =======================================================================
     */

    static void on_start(void* arg) {
        auto* ctx = reinterpret_cast<start_context*>(arg);
        ctx->this_client->handle_start(std::unique_ptr<start_context>{ctx});
    }

    static void on_stop(void* arg) {
        auto* ctx = reinterpret_cast<stop_context*>(arg);
        ctx->this_client->handle_stop(std::unique_ptr<stop_context>{ctx});
    }

    static void on_emplace_connection(void* arg) {
        auto* ctx = reinterpret_cast<emplace_connection_context*>(arg);
        ctx->this_client->handle_emplace_connection(
          std::unique_ptr<emplace_connection_context>(ctx));
    }

    static void on_remove_connection(void* arg){
        auto* ctx = reinterpret_cast<remove_connection_context*>(arg);
        if (ctx->conn && not ctx->conn->is_terminated()) {
            ctx->conn->request_shutdown();
        }
        ctx->cb(true);
        delete ctx;
    }

    static int rdma_client_io_poller(void* arg) {
        auto* this_client = reinterpret_cast<client*>(arg);
        return this_client->handle_core_poll();
    }

    static int rdma_client_drain_poller(void* arg) {
        auto* this_client = reinterpret_cast<client*>(arg);
        return this_client->handle_stop_poll();
    }

public:

    /*
     * =======================================================================
     * class callbacks
     * =======================================================================
     */

    void handle_start(std::unique_ptr<start_context> ctx) {
        if (_is_started) { return; }
        _is_started = true;
        if (_thread)
            _rdma_client_io_poller.register_poller(rdma_client_io_poller, this, 0, "rdma_client_io_poller");

        if (ctx->on_start_cb) {
            ctx->on_start_cb.value()();
        }
        SPDK_INFOLOG(msg, "Rpc client started\n");
    }

    void handle_stop(std::unique_ptr<stop_context> ctx) {
        if (_is_terminated) {
            return;
        }

        SPDK_NOTICELOG(
          "Start stop the rpc client, connections=%lu connect_tasks=%lu cm_records=%lu dispatch=%lu\n",
          _connections.size(),
          _connect_tasks.size(),
          _cm_records.size(),
          _cqe_dispatch_map.size());
        for (auto& conn_pair : _connections) {
            conn_pair.second->request_shutdown();
        }

        _is_terminated = true;
        auto cancelled = std::move(_pending_resolutions);
        for (auto& pending : cancelled) pending.request->cb(false, nullptr);
        _stop_ctx = std::move(ctx);
        _stop_timeout_at = std::chrono::system_clock::now() + _opts->shutdown_timeout;
        if (_thread)
            _rdma_client_drain_poller.register_poller(rdma_client_drain_poller, this, 0, "rdma_client_drain_poller");
    }

    void handle_emplace_connection(std::unique_ptr<emplace_connection_context> ctx) {
        if (_is_terminated) {
            ctx->cb(false, nullptr);
            return;
        }
        addrinfo hints{};
        hints.ai_flags = AI_NUMERICHOST | AI_NUMERICSERV;
        hints.ai_socktype = SOCK_STREAM;
        addrinfo* numeric = nullptr;
        if (::getaddrinfo(ctx->addr.c_str(), nullptr, &hints, &numeric) == 0) {
            ::freeaddrinfo(numeric);
            dial(std::move(ctx));
            return;
        }
        auto lookup = std::make_shared<address_lookup>(ctx->addr, ctx->port);
        if (!address_lookup::start_async(lookup)) {
            ctx->cb(false, nullptr);
            return;
        }
        _pending_resolutions.push_back({std::move(ctx), std::move(lookup),
          std::chrono::steady_clock::now() + std::chrono::seconds{2}});
    }

    bool poll_address_resolution() {
        const auto count = std::min(size_t{8}, _pending_resolutions.size());
        const auto now = std::chrono::steady_clock::now();
        for (size_t i = 0; i < count; ++i) {
            auto iter = _pending_resolutions.begin();
            _pending_resolutions.splice(_pending_resolutions.end(), _pending_resolutions, iter);
            const bool ready = iter->lookup->ready.load(std::memory_order_acquire);
            if (!ready && now < iter->deadline) continue;
            auto pending = std::move(*iter);
            _pending_resolutions.erase(iter);
            char host[NI_MAXHOST];
            const auto* result = ready ? pending.lookup->request.ar_result : nullptr;
            if (!result || ::getnameinfo(result->ai_addr, result->ai_addrlen,
                                          host, sizeof(host), nullptr, 0, NI_NUMERICHOST) != 0) {
                pending.request->cb(false, nullptr);
            } else {
                pending.request->addr = host;
                dial(std::move(pending.request));
            }
            return true;
        }
        return false;
    }

    void dial(std::unique_ptr<emplace_connection_context> ctx) {
        endpoint ep = *(_opts->ep);
        ep.addr = ctx->addr;
        ep.port = ctx->port;
        ep.passive = false;
        std::unique_ptr<socket> sock;
        try {
            sock = std::make_unique<socket>(ep, *_pd, _channel.value());
        } catch (const std::exception& error) {
            SPDK_ERRLOG("Failed to start RDMA dial to %s:%u: %s\n", ep.addr.c_str(), ep.port, error.what());
            ctx->cb(false, nullptr);
            return;
        }
        auto* cm_id = sock->id();
        auto conn = std::make_shared<connection>(
          connection_id{},
          _cq_dispatch_id++,
          std::move(sock),
          _opts,
          _meta_pool,
          _data_pool,
          _busy_connections,
          _busy_priority_connections,
          shared_from_this(),
          _sock_id, _memory_backend);
        auto conn_task = std::make_unique<connect_task>(conn, std::move(ctx->cb));
        _connect_tasks.emplace(cm_id, std::move(conn_task));
    }

    void process_connect_retry() {
        if (_connect_tasks.empty()) {
            return;
        }

        auto conn_task_pair = _connect_tasks.begin();
        for (; conn_task_pair != _connect_tasks.end(); ++conn_task_pair) {
            if (not conn_task_pair->second) {
                continue;
            }

            auto* task_ptr = conn_task_pair->second.get();
            if (task_ptr->conn_state != connect_state::connect_failed) {
                continue;
            }

            if (not task_ptr->retry_ctx) {
                task_ptr->retry_ctx = std::make_unique<reconnect_context>();
                continue;
            }

            if (task_ptr->retry_ctx->connect_fail_at + _opts->retry_interval > std::chrono::system_clock::now()) {
                continue;
            }

            task_ptr->retry_ctx->retry_times++;
            task_ptr->retry_ctx->connect_fail_at = std::chrono::system_clock::now();
            if (task_ptr->retry_ctx->retry_times > _opts->connect_max_retry) {
                auto failed = task_ptr->conn;
                auto callback = std::move(task_ptr->cb);
                const auto& destination = failed->fd().get_endpoint();
                SPDK_ERRLOG("RDMA connect to %s:%u exhausted %lu attempts\n",
                            destination.addr.c_str(), static_cast<unsigned>(destination.port),
                            task_ptr->retry_ctx->retry_times);
                const auto cm_id = failed->fd().id();
                _connect_tasks.erase(cm_id);
                _cm_records.erase(cm_id);
                const auto connection = _connections.find(failed->id());
                if (connection != _connections.end() && connection->second == failed)
                    _connections.erase(connection);
                callback(false, nullptr);
                break;
            }

            SPDK_INFOLOG(msg, 
              "Try to connect %s at the %lu times\n",
              task_ptr->conn->fd().peer_address().c_str(),
              task_ptr->retry_ctx->retry_times);

            auto old_fd_id = task_ptr->conn->fd().id();
            auto old_conn_id = task_ptr->conn->id();
            std::unique_ptr<socket> sock;
            try {
                sock = std::make_unique<socket>(task_ptr->conn->fd().get_endpoint(), *_pd, _channel.value());
            } catch (const std::exception& error) {
                SPDK_ERRLOG("Cannot retry RDMA dial: %s\n", error.what());
                continue;
            }
            auto new_fd_id = sock->id();
            task_ptr->conn = std::make_shared<connection>(
              connection_id{},
              _cq_dispatch_id++,
              std::move(sock),
              _opts,
              _meta_pool,
              _data_pool,
              _busy_connections,
              _busy_priority_connections,
              shared_from_this(),
              _sock_id, _memory_backend);
            // Do not reorder the erase and emplace operations here
            _cm_records.emplace(new_fd_id, task_ptr->conn);
            _cm_records.erase(old_fd_id);
            _connections.erase(old_conn_id);
            _connections.emplace(task_ptr->conn->id(), task_ptr->conn);
            task_ptr->conn_state = connect_state::wait_address_resolved;
            SPDK_DEBUGLOG(
              msg,
              "erased old cm id %p, emplaced new cm id %p; "
              "erased old conn id %ld, emplaced new conn id %ld\n",
              old_fd_id, task_ptr->conn->fd().id(),
              old_conn_id.value(), task_ptr->conn->id().value());
            auto conn_task = std::move(conn_task_pair->second);
            _connect_tasks.emplace(new_fd_id, std::move(conn_task));
        }
        std::erase_if(_connect_tasks, [] (const auto& pair) {
            return not pair.second;
        });
    }

    void process_connect_task(::rdma_cm_event* evt) {
        auto task_it = _connect_tasks.find(evt->id);
        if (task_it == _connect_tasks.end()) {
            SPDK_ERRLOG(
              "ERROR: Cant find the connect task of cm id %p on event %s in connect tasks map\n",
              evt->id, ::rdma_event_str(evt->event));

            auto cm_rd_it = _cm_records.find(evt->id);
            if (cm_rd_it != _cm_records.end()) {
                SPDK_ERRLOG(
                  "ERROR: cm id %p should not occur in cm records map on event %s\n",
                  evt->id, ::rdma_event_str(evt->event));
                std::raise(SIGINT);
            }

            return;
        }

        auto evt_val = evt->event;
        auto* task_ptr = task_it->second.get();
        auto& fd = task_it->second->conn->fd();
        switch (task_ptr->conn_state) {
        case connect_state::wait_address_resolved: {
            auto ret = fd.is_resolve_address_done(evt);
            if (ret == 0) {
                try {
                    fd.resolve_route();
                    task_ptr->conn_state = connect_state::wait_route_resolved;
                } catch (const std::exception& error) {
                    SPDK_ERRLOG("Cannot start RDMA route resolution: %s\n", error.what());
                    task_ptr->conn_state = connect_state::connect_failed;
                }
            } else {
                SPDK_ERRLOG(
                  "ERROR: resolve route failed when connecting %s\n",
                  fd.peer_address().c_str());
                task_ptr->conn_state = connect_state::connect_failed;
            }
            break;
        }
        case connect_state::wait_route_resolved: {
            auto ret = fd.is_resolve_route_done(evt);
            if (ret == 0) {
                try {
                    fd.create_qp(*_pd, _cq->cq());
                } catch (const std::exception& error) {
                    SPDK_ERRLOG("Cannot create RDMA dial QP: %s\n", error.what());
                    task_ptr->conn_state = connect_state::connect_failed;
                    break;
                }
                auto rc = fd.start_connect();
                if (rc) {
                    SPDK_ERRLOG(
                      "ERROR: Connect to %s error, '%s'\n",
                      fd.peer_address().c_str(),
                      rc->message().c_str());
                    task_ptr->conn_state = connect_state::connect_failed;
                } else {
                    task_ptr->conn_state = connect_state::wait_connect_established;
                }
            } else {
                SPDK_ERRLOG(
                  "ERROR: resolve route filaed when connecting %s\n",
                  fd.peer_address().c_str());
                task_ptr->conn_state = connect_state::connect_failed;
            }
            break;
        }
        case connect_state::wait_connect_established: {
            auto ret = fd.is_established(evt);
            if (ret == 0) {
                try {
                    task_ptr->conn->start();
                } catch (const unavailable& error) {
                    SPDK_ERRLOG("RDMA receive pool unavailable: %s\n", error.what());
                    auto failed = task_ptr->conn;
                    auto done = std::move(task_ptr->cb);
                    _connect_tasks.erase(fd.id());
                    failed->shutdown_now();
                    done(false, nullptr);
                    break;
                }
                task_ptr->conn->generate_id(_serial++);
                _cm_records.emplace(fd.id(), task_ptr->conn);
                _connections.emplace(task_ptr->conn->id(), task_ptr->conn);
                _cqe_dispatch_map.emplace(task_ptr->conn->dispatch_id(), task_ptr->conn);
                _poll_connections.push_back(task_ptr->conn);
                task_ptr->conn->per_post_recv();
                SPDK_INFOLOG(msg, "Connected to %s\n", task_ptr->conn->fd().peer_address().c_str());
                task_ptr->cb(true, task_ptr->conn);
                _connect_tasks.erase(fd.id());
            } else {
                SPDK_ERRLOG(
                  "ERROR: Wait 'RDMA_CM_EVENT_ESTABLISHED' failed when connecting %s\n",
                  fd.peer_address().c_str());
                task_ptr->conn_state = connect_state::connect_failed;
            }
            break;
        }
        default:
            break;
        }
    }

    void handle_cm_event() {
        process_connect_retry();

        auto* evt = _channel.poll();
        if (not evt) { return; }

        SPDK_INFOLOG(
          msg,
          "receive rdma cm event: %s, cm id: %p\n",
          ::rdma_event_str(evt->event), evt->id);

        if (_connect_tasks.contains(evt->id)) {
            process_connect_task(evt);
            return;
        }

        auto it = _cm_records.find(evt->id);
        if (it == _cm_records.end()) {
            SPDK_ERRLOG(
              "ERROR: Received cm event %s, but the cm id can not be found in cm observers\n",
              ::rdma_event_str(evt->event));

            ::rdma_ack_cm_event(evt);
            return;
        }

        auto conn_it = _connections.find(it->second->id());
        if (conn_it == _connections.end()) {
            SPDK_ERRLOG(
              "ERROR: Received cm event %s, but the connection id(%lu) can not be found in connection map\n",
              ::rdma_event_str(evt->event), it->second->id().value());
            _cm_records.erase(it);
            ::rdma_ack_cm_event(evt);

            return;
        }

        SPDK_INFOLOG(
          msg,
          "Received rdma cm event '%s' on rdma cm id %p\n",
          ::rdma_event_str(evt->event),
          conn_it->second->fd().id());

        try {
            conn_it->second->fd().process_event_directly(evt);
            ::rdma_ack_cm_event(evt);
            evt = nullptr;
        } catch (...) {
            auto evt_id = evt->id;
            ::rdma_ack_cm_event(evt);
            evt = nullptr;

            SPDK_ERRLOG(
              "ERROR: failed process cm event, will close the connection(rdma cm id: %p)\n",
              evt_id);

            SPDK_INFOLOG(msg, "Reomve the connection(id: %p)\n", evt_id);
            conn_it->second->request_shutdown(connection::state::bad_event);
        }

        if (evt) {
            ::rdma_ack_cm_event(evt);
        }
    }

    int handle_core_poll() {
        const int cq_result = poll_completion_queue();
        bool busy = cq_result == SPDK_POLLER_BUSY;
        if (!_pending_resolutions.empty()) busy |= poll_address_resolution();
        // Keep a bounded round-robin pass. A completion can erase a connection
        // from the dispatch maps, so the poll list keeps it alive through the call.
        constexpr size_t connection_budget = 64;
        const auto count = std::min(connection_budget, _poll_connections.size());
        for (size_t i = 0; i < count; ++i) {
            auto current = _poll_connections.begin();
            auto conn = *current;
            busy |= conn->handle_poll() == SPDK_POLLER_BUSY;
            if (conn->is_terminated())
                _poll_connections.erase(current);
            else
                _poll_connections.splice(_poll_connections.end(), _poll_connections, current);
        }
        return busy ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;
    }

    int poll_completion_queue() {
        handle_cm_event();

        auto rc = _cq->poll(_wcs.get(), _opts->poll_cq_batch_size);
        if (rc < 0) {
            SPDK_ERRLOG("ERROR: Poll cq error '%s', stop the server\n", std::strerror(errno));
            handle_stop(nullptr);
            return SPDK_POLLER_IDLE;
        }

        if (rc == 0) {
            return SPDK_POLLER_IDLE;
        }

        ::ibv_wc* cqe{nullptr};
        std::shared_ptr<connection> conn{nullptr};
        work_request_id::dispatch_id_type dis_id;
        decltype(_cqe_dispatch_map)::iterator dispatch_it{};
        std::optional<std::error_code> errc{};

        for (int i{0}; i < rc; ++i) {
            cqe = &(_wcs[i]);
            SPDK_DEBUGLOG(msg, "polled cqe with opcode %s\n", completion_queue::op_name(cqe->opcode).c_str());
            dis_id = work_request_id::dispatch_id(cqe->wr_id);
            auto dispatch_it = _cqe_dispatch_map.find(dis_id);
            if (dispatch_it == _cqe_dispatch_map.end()) {
                SPDK_NOTICELOG(
                  "cant find the connection with dispatch id %ld, work request id %ld, cqe opcode is %s\n",
                  dis_id, cqe->wr_id, completion_queue::op_name(cqe->opcode).c_str());
                continue;
            }

            conn = dispatch_it->second;

            if (cqe->status != ::IBV_WC_SUCCESS) {
                if (not conn->is_terminated()) {
                    conn->fd().update_qp_attr();
                    SPDK_ERRLOG(
                      "ERROR: Got error wc, wc.vendor_err=%d, wc.status=%s, qp.state=%s\n",
                      cqe->vendor_err,
                      socket::wc_status_name(cqe->status).c_str(),
                      conn->fd().qp_state_str().c_str());
                    conn->request_shutdown(connection::state::bad_event);
                }

                continue;
            }

            conn->cqe_list.push_back(*cqe);
        }

        return SPDK_POLLER_BUSY;
    }

    int handle_stop_poll() {
        auto timeout = _stop_timeout_at < std::chrono::system_clock::now();
        if (timeout) {
            for (auto& [id, conn] : _connections) {
                if (!conn->is_terminated() && conn->shutdown_drained())
                    conn->shutdown_now();
            }
        }
        if (timeout && !all_connection_termianted()) {
            SPDK_WARNLOG(
              "rpc client stop timeout: connections=%lu connect_tasks=%lu cm_records=%lu dispatch=%lu\n",
              _connections.size(),
              _connect_tasks.size(),
              _cm_records.size(),
              _cqe_dispatch_map.size());
        }
        if (timeout or all_connection_termianted()) {
            free_resources();
        }

        return SPDK_POLLER_IDLE;
    }

public:

    /*
     * =======================================================================
     * public methods
     * =======================================================================
     */

    void start(std::optional<std::function<void()>> on_start_cb = std::nullopt) {
        SPDK_DEBUGLOG(msg, "sending rpc client start message\n");
        auto ctx = std::make_unique<start_context>(start_context{this, std::move(on_start_cb)});
        if (!_thread || ::spdk_get_thread() == _thread) {
            handle_start(std::move(ctx));
            return;
        }
        const int rc = ::spdk_thread_send_msg(_thread, on_start, ctx.get());
        if (rc != 0)
            throw std::runtime_error{"failed to schedule RDMA client start"};
        ctx.release();
    }

    void stop(std::optional<std::function<void()>>&& on_stop_cb = std::nullopt) {
        auto ctx = std::make_unique<stop_context>(stop_context{this, std::move(on_stop_cb)});
        if (!_thread || ::spdk_get_thread() == _thread) {
            handle_stop(std::move(ctx));
            return;
        }
        const int rc = ::spdk_thread_send_msg(_thread, on_stop, ctx.get());
        if (rc != 0)
            throw std::runtime_error{"failed to schedule RDMA client stop"};
        ctx.release();
    }

    void emplace_connection(
      std::string addr, uint16_t port,
      std::function<void(bool, std::shared_ptr<connection>)> cb) {
        auto ctx = std::make_unique<emplace_connection_context>(
          emplace_connection_context{this, std::move(addr), port, std::move(cb)});
        if (!_thread) {
            handle_emplace_connection(std::move(ctx));
        } else if (spdk_thread_send_msg(_thread, on_emplace_connection, ctx.get()) == 0) {
            ctx.release();
        } else {
            ctx->cb(false, nullptr);
        }
    }

    void remove_connection(std::shared_ptr<msg::rdma::client::connection> conn,
      std::function<void(bool)> cb){
        auto ctx = std::make_unique<remove_connection_context>(
          remove_connection_context{std::move(cb), std::move(conn)});
        if (!_thread) {
            on_remove_connection(ctx.release());
        } else if (spdk_thread_send_msg(_thread, on_remove_connection, ctx.get()) == 0) {
            ctx.release();
        } else {
            ctx->cb(false);
        }
    }

    ::spdk_thread* get_thread() noexcept {
        return _thread;
    }

    bool is_start() noexcept {
        return _is_started;
    }

    int poll_manual() {
        if (_thread || !_is_started || _resources_freed) return SPDK_POLLER_IDLE;
        const auto activity = handle_core_poll();
        if (_is_terminated && !_resources_freed) handle_stop_poll();
        return activity;
    }

    bool stopped() const noexcept { return _resources_freed; }

private:

    bool _is_started{false};
    bool _is_terminated{false};
    std::shared_ptr<options> _opts{nullptr};
    connection_id::serial_type _serial{0};
    work_request_id::connection_id_type _cq_dispatch_id{1};
    std::shared_ptr<device> _dev{nullptr};
    std::unique_ptr<protection_domain> _pd{nullptr};
    std::shared_ptr<completion_queue> _cq{nullptr};
    ::spdk_thread* _thread{nullptr};
    utils::simple_poller _rdma_client_io_poller{};
    utils::simple_poller _rdma_client_drain_poller{};
    std::unique_ptr<::ibv_wc[]> _wcs{nullptr};

    std::unordered_map<work_request_id::dispatch_id_type, std::shared_ptr<connection>> _cqe_dispatch_map{};
    std::list<std::shared_ptr<connection>> _poll_connections;
    std::unordered_map<connection_id, std::shared_ptr<connection>> _connections{};
    std::unordered_map<::rdma_cm_id*, std::shared_ptr<connection>> _cm_records{};
    std::list<pending_resolution> _pending_resolutions;
    std::unordered_map<::rdma_cm_id*, std::unique_ptr<connect_task>> _connect_tasks{};
    int _sock_id{SPDK_ENV_SOCKET_ID_ANY};
    memory_backend _memory_backend;
    std::shared_ptr<memory_pool<::ibv_send_wr>> _meta_pool{nullptr};
    std::shared_ptr<memory_pool<::ibv_send_wr>> _data_pool{nullptr};

    std::shared_ptr<native_payload_pool> _native_payload_pool;

    std::shared_ptr<std::list<std::weak_ptr<connection>>> _busy_connections{
      std::make_shared<std::list<std::weak_ptr<connection>>>()};
    std::shared_ptr<std::list<std::weak_ptr<connection>>> _busy_priority_connections{
      std::make_shared<std::list<std::weak_ptr<connection>>>()};

    event_channel _channel{};
    std::chrono::system_clock::time_point _stop_timeout_at{};
    std::unique_ptr<stop_context> _stop_ctx{nullptr};
    bool _resources_freed{false};
};

} // namespace rdma
} // namespace msg
