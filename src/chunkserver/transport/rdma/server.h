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
#include "transport/rdma/socket.h"
#include "transport/rdma/transport_data.h"
#include <spdk/string.h>
#include "transport/rdma/work_request_id.h"
#include "transport/rdma/controller.h"
#include "transport/transport_metrics.h"
#include "runtime/observability/io_metrics.h"
#include "runtime/simple_poller.h"
#include "runtime/utils.h"

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <google/protobuf/service.h>

#include <boost/property_tree/ptree.hpp>

#include <chrono>
#include <deque>
#include <memory>
#include <unordered_map>

#include <endian.h>

#define omnistore_rpc_server_key(k) "msg_server_"#k
#define conf_or_server(json_conf, opts, opts_key) conf_or_s(json_conf, omnistore_rpc_server_key(opts_key), opts, opts_key)
#define omnistore_rpc_server_printv(k, v, os) os << omnistore_rpc_server_key(k) << ": " << v << "\n"
#define omnistore_rpc_server_print_suf(k, v, suf, os) os << omnistore_rpc_server_key(k) << ": " << v << suf << "\n"
#define omnistore_rpc_server_print(k, o, os) omnistore_rpc_server_printv(k, o.k, os)
namespace msg {
namespace rdma {

class server {

private:

    struct cm_record {
        std::optional<connection_id> conn_id{};
        std::unique_ptr<socket> sock{nullptr};
    };

    struct rpc_task;

    struct active_rpc {
        rpc_task* receiving{};
        std::unique_ptr<transport_data> sent_reply;
    };

    struct connection_record {
        std::unique_ptr<socket> sock;
        work_request_id dispatch_id;
        std::unique_ptr<memory_pool<::ibv_recv_wr>> recv_pool{nullptr};
        std::unique_ptr<memory_pool<::ibv_recv_wr>::net_context*[]> recv_ctx{nullptr};
        std::unordered_map<work_request_id::value_type, memory_pool<::ibv_recv_wr>::net_context*> recv_ctx_map{};
        std::unordered_map<transport_data::correlation_index_type, active_rpc> rpc_tasks{};
        std::deque<transport_data*> split_reads;
        bool should_signal{false};
        int32_t unsignaled_posted_wr{0};
    };

    struct rpc_task {
        using server_id_type = uint64_t;

        server_id_type server_id{0};
        transport_data::correlation_index_type id{0};
        std::shared_ptr<connection_record> conn{};
        std::unique_ptr<google::protobuf::Message> request_body{nullptr};
        std::unique_ptr<google::protobuf::Message> response_body{nullptr};
        std::unique_ptr<rpc_controller> rpc_ctrlr{nullptr};
        google::protobuf::Closure* done{nullptr};
        std::unique_ptr<transport_data> request_data{nullptr};
        std::unique_ptr<transport_data> response_data{nullptr};
        memory_pool<::ibv_recv_wr>::net_context* recv_ctx{nullptr};
        std::optional<status> reply_status{};
        bool reply_serialized{};
        std::chrono::system_clock::time_point start_at{std::chrono::system_clock::now()};
        std::optional<std::chrono::steady_clock::time_point> payload_wait_until;
        server* this_server{nullptr};
    };

public:

    class service {
    public:
        using value = google::protobuf::Service;
        using pointer = value*;
        using value_descriptor_type = google::protobuf::ServiceDescriptor;
        using value_descriptor_pointer = value_descriptor_type*;
        using method_descriptor_type = google::protobuf::MethodDescriptor;
        using method_descriptor_pointer = method_descriptor_type*;

        service() = delete;

        service(pointer s, const value_descriptor_pointer d) : data{s}, descriptor{d} {
            if (not data) {
                SPDK_ERRLOG("ERROR: null service pointer\n");
                throw std::invalid_argument{"null service pointer"};
            }

            if (not descriptor) {
                SPDK_ERRLOG("ERROR: null service descriptor pointer\n");
                throw std::invalid_argument{"null service descriptor pointer"};
            }

            method_descriptor_pointer m{nullptr};
            for (int i{0}; i < descriptor->method_count(); ++i) {
                m = const_cast<method_descriptor_pointer>(descriptor->method(i));
                methods.emplace(m->name(), m);
            }
        }

        service(const service&) = delete;

        service(service&&) = default;

        service& operator=(const service&) = delete;

        service& operator=(service&&) = delete;

        ~service() noexcept = default;

        pointer data{nullptr};
        const value_descriptor_pointer descriptor{nullptr};
        std::unordered_map<std::string_view, method_descriptor_pointer> methods{};
    };

    struct stop_context {
        server* this_server{nullptr};
        std::optional<std::function<void()>> on_stop_cb{std::nullopt};
        std::chrono::system_clock::time_point timeout_at{std::chrono::system_clock::now()};
    };

    struct add_service_ctx {
        service::pointer service_ptr{nullptr};
        server* this_server{nullptr};
    };

public:

    struct options {
        std::string bind_address{};
        uint16_t port{};
        int listen_backlog{1024};
        size_t poll_cq_batch_size{128};
        size_t metadata_memory_pool_capacity{16384};
        size_t metadata_memory_pool_element_size{1024};
        size_t data_memory_pool_capacity{16384};
        size_t data_memory_pool_element_size{8192};
        size_t per_post_recv_num{512};
        std::chrono::system_clock::duration rpc_timeout{std::chrono::seconds{5}};
        std::chrono::system_clock::duration shutdown_timeout{std::chrono::microseconds{0}};
        std::chrono::system_clock::duration slow_method{std::chrono::seconds{1}};
        std::unique_ptr<endpoint> ep{nullptr};

        friend std::ostream& operator<<(std::ostream& os, const options& o) {
            os << "[server]\n";
            omnistore_rpc_server_print(poll_cq_batch_size, o, os);
            omnistore_rpc_server_print(metadata_memory_pool_capacity, o, os);
            omnistore_rpc_server_print(metadata_memory_pool_element_size, o, os);
            omnistore_rpc_server_print(data_memory_pool_capacity, o, os);
            omnistore_rpc_server_print(data_memory_pool_element_size, o, os);
            omnistore_rpc_server_print(per_post_recv_num, o, os);

            auto rpc_timeout_interval = std::chrono::duration_cast<std::chrono::microseconds>(o.rpc_timeout).count();
            omnistore_rpc_server_print_suf(rpc_timeout_us, rpc_timeout_interval, "us", os);

            auto shutdown_us = std::chrono::duration_cast<std::chrono::microseconds>(o.shutdown_timeout).count();
            omnistore_rpc_server_print_suf(shutdown_timeout_us, shutdown_us, "us", os);

            auto slow_method_interval = std::chrono::duration_cast<std::chrono::microseconds>(o.slow_method).count();
            omnistore_rpc_server_print_suf(slow_method_us, slow_method_interval, "us", os);

            os << *(o.ep);

            return os;
        }
    };

    static std::shared_ptr<options> make_options(const boost::property_tree::ptree& conf) {
        auto opts = std::make_shared<options>();
        conf_or_server(conf, opts, listen_backlog);
        conf_or_server(conf, opts, poll_cq_batch_size);
        conf_or_server(conf, opts, metadata_memory_pool_capacity);
        conf_or_server(conf, opts, metadata_memory_pool_element_size);
        conf_or_server(conf, opts, data_memory_pool_capacity);
        conf_or_server(conf, opts, data_memory_pool_element_size);
        conf_or_server(conf, opts, per_post_recv_num);

        if (conf.count("msg_server_rpc_timeout_us") != 0) {
            auto timeout_us = conf.get_child("msg_server_rpc_timeout_us").get_value<int64_t>();
            opts->rpc_timeout = std::chrono::microseconds{timeout_us};
        }

        if (conf.count("msg_client_shutdown_timeout_us") != 0) {
            auto shutdown_timeout_us = conf.get_child("msg_client_shutdown_timeout_us").get_value<int64_t>();
            opts->shutdown_timeout = std::chrono::microseconds{shutdown_timeout_us};
        }

        if (conf.count("msg_server_slow_method_us") != 0) {
            auto slow_method_us = conf.get_child("msg_server_slow_method_us").get_value<int64_t>();
            opts->slow_method = std::chrono::microseconds{slow_method_us};
        }

        if (conf.count("msg_server_bind_address") != 0) {
            opts->bind_address = conf.get_child("msg_server_bind_address").get_value<std::string>();
        }

        opts->ep = std::make_unique<endpoint>(conf);

        return opts;
    }

public:

    server() = delete;

    // The caller owns the SPDK thread and keeps it alive through stop().
    server(::spdk_thread* thread, std::shared_ptr<options> opts,
           int sock_id = SPDK_ENV_SOCKET_ID_ANY,
           std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool = {})
      : _thread{thread}
      , _rdma_server_cm_poller{_thread}
      , _rdma_server_io_poller{_thread}
      , _rdma_server_drain_poller{_thread}
      , _opts{std::move(opts)}
      , _dev{std::make_shared<device>(process_ib_event)}
      , _pd{std::make_unique<protection_domain>(_dev, _opts->ep->device_name)}
      , _cq{std::make_shared<completion_queue>(_opts->ep->cq_num_entries, *_pd)}
      , _listener{nullptr}
      , _wcs{std::make_unique<::ibv_wc[]>(_opts->poll_cq_batch_size)}
      , _sock_id{sock_id}
      , _meta_pool{
        std::make_shared<memory_pool<::ibv_send_wr>>(
        _pd->value(), "srv_meta",
        _opts->metadata_memory_pool_capacity,
        _opts->metadata_memory_pool_element_size, 0, _sock_id)}
      , _data_pool{std::make_shared<memory_pool<::ibv_send_wr>>(
        _pd->value(), "srv_data",
        _opts->data_memory_pool_capacity,
        _opts->data_memory_pool_element_size, 0, _sock_id, std::move(payload_pool))} {
        if (_opts->bind_address.empty()) {
            auto ipv4_address = _dev->get_ipv4(_opts->ep->device_name);

            if (not ipv4_address) {
                throw std::runtime_error{"cant query the ipv4"};
            }

            _opts->bind_address = *ipv4_address;
            SPDK_INFOLOG(msg, "Use ipv4 %s for listening\n", ipv4_address.value().c_str());
        } else {
            SPDK_INFOLOG(msg, "Use configured ipv4 %s for listening\n", _opts->bind_address.c_str());
        }
    }

    server(const server&) = delete;

    server(server&&) = delete;

    server& operator=(const server&) = delete;

    server& operator=(server&&) = delete;

    ~server() noexcept {
        for (auto& [id, conn] : _connections) {
            release_connection_buffers(*conn);
        }
    }

private:

    /*
     * =======================================================================
     * private methods
     * =======================================================================
     */

    bool is_timeout(const rpc_task* task) noexcept {
        return task->start_at + _opts->rpc_timeout < std::chrono::system_clock::now();
    }

    bool is_all_tasks_done() noexcept {
        return _task_list.empty() and
               _read_task_list.empty() and
               _on_fligh_tasks.empty() and
               _reply_task_list.empty();
    }

    void handle_timeout_task(std::unique_ptr<rpc_task> task) {
        SPDK_ERRLOG("ERROR: Timeout on task %d\n", task->id);
        task->reply_status = status::request_timeout;
        make_response_data(task.get(), task->reply_status.value());
        task->conn->rpc_tasks.erase(task->id);
        _reply_task_list.push_back(std::move(task));
    }

    void release_connection_buffers(connection_record& conn) noexcept {
        conn.sock->close();
        conn.recv_ctx_map.clear();
        conn.split_reads.clear();
        if (conn.recv_ctx) conn.recv_pool->put_bulk(std::move(conn.recv_ctx), _opts->per_post_recv_num);
        conn.rpc_tasks.clear();
    }

    void close_connection(connection_record* conn) {
        if (conn->sock->is_closed()) return;
        auto* sock_cm_id = conn->sock->id();
        release_connection_buffers(*conn);
        _cqe_dispatch_map.erase(conn->dispatch_id.dispatch_id());
        _cm_records.erase(sock_cm_id);
        _connections.erase(sock_cm_id);
    }

    auto post_recv(connection_record* conn, memory_pool<::ibv_recv_wr>::net_context* recv_ctx) {
        transport_data::prepare_post_receive(recv_ctx);
        auto old_wr_id = recv_ctx->wr.wr_id;
        conn->dispatch_id.inc_request_id();
        recv_ctx->wr.wr_id = conn->dispatch_id.value();
        recv_ctx->wr.next = nullptr;
        auto rc = conn->sock->receive(&(recv_ctx->wr));
        conn->recv_ctx_map.emplace(recv_ctx->wr.wr_id, recv_ctx);
        conn->recv_ctx_map.erase(old_wr_id);
        SPDK_DEBUGLOG(msg, "posted 1 receive wr\n");

        return rc;
    }

    void per_post_recv(connection_record* conn) {
        conn->recv_ctx = conn->recv_pool->get_bulk(_opts->per_post_recv_num);
        for (size_t i{0}; i < _opts->per_post_recv_num - 1; ++i) {
            transport_data::prepare_post_receive(conn->recv_ctx[i]);
            conn->dispatch_id.inc_request_id();
            conn->recv_ctx[i]->wr.wr_id = conn->dispatch_id.value();
            conn->recv_ctx[i]->wr.next = &(conn->recv_ctx[i + 1]->wr);
            conn->recv_ctx_map.emplace(conn->recv_ctx[i]->wr.wr_id, conn->recv_ctx[i]);
        }

        transport_data::prepare_post_receive(conn->recv_ctx[_opts->per_post_recv_num - 1]);
        conn->dispatch_id.inc_request_id();
        conn->recv_ctx[_opts->per_post_recv_num - 1]->wr.wr_id = conn->dispatch_id.value();
        conn->recv_ctx[_opts->per_post_recv_num - 1]->wr.next = nullptr;
        conn->recv_ctx_map.emplace(
          conn->recv_ctx[_opts->per_post_recv_num - 1]->wr.wr_id,
          conn->recv_ctx[_opts->per_post_recv_num - 1]);

        auto err = conn->sock->receive(&(conn->recv_ctx[0]->wr));
        if (err) {
            SPDK_ERRLOG(
              "ERROR: post %ld receive wrs error, '%s'\n",
              _opts->per_post_recv_num,
              err->message().c_str());
            close_connection(conn);
        }
        SPDK_DEBUGLOG(msg, "post %ld receive wrs\n", _opts->per_post_recv_num);
    }

    void handle_connect_request(::rdma_cm_event* evt) {
        const auto peer_offered_split_frame = offers_split_frame(evt->param.conn.private_data,
                                                               evt->param.conn.private_data_len);
        auto* id = evt->id;
        ::rdma_ack_cm_event(evt);
        id->pd = _pd->value();
        auto sock = std::make_unique<socket>(id, _cq->cq(), *_pd);
        SPDK_DEBUGLOG(
          msg,
          "add cm observer with id %p, current observers' size is %ld\n",
          sock->id(), _cm_records.size());

        auto rc = sock->accept(peer_offered_split_frame);
        if (rc) {
            SPDK_ERRLOG(
              "ERROR: Accept error on fd(id: %p): %s\n",
              sock->id(), rc->message().c_str());

            return;
        }
        _cm_records.emplace(sock->id(), std::move(sock));
        SPDK_INFOLOG(msg, "acceptd on rdma cm event(id: %p)\n", id);
    }

    void handle_connection_established(::rdma_cm_event* evt) {
        auto* id = evt->id;
        ::rdma_ack_cm_event(evt);
        auto it = _cm_records.find(id);

        if (it == _cm_records.end() || !it->second) {
            SPDK_ERRLOG(
              "ERROR: Received established cm event with id(%p) not found in cm observers\n",
              id);

            return;
        }

        auto& sock = it->second;
        SPDK_INFOLOG(
          msg,
          "connection %s => %s:%d established\n",
          sock->peer_address().c_str(),
          _opts->bind_address.c_str(),
          _opts->port);

        auto* pd = sock->pd();
        work_request_id dis_id{_cq_dispatch_id++};
        auto conn = std::make_shared<connection_record>(
          std::move(sock), dis_id,
          std::make_unique<memory_pool<::ibv_recv_wr>>(
            pd, OMNISTORE_FMT_1("srv_recv_%1%", utils::random_string(5)),
            _opts->per_post_recv_num,
            _opts->metadata_memory_pool_element_size, 0, _sock_id));
        _connections.emplace(id, conn);
        _cqe_dispatch_map.emplace(conn->dispatch_id.dispatch_id(), conn);
        per_post_recv(conn.get());
    }

    void handle_other_cm_event(::rdma_cm_event* evt) {
        auto it = _cm_records.find(evt->id);
        if (it == _cm_records.end()) {
            SPDK_ERRLOG(
              "ERROR: Received cm event %s, but the cm id can not be found in cm observers\n",
              ::rdma_event_str(evt->event));

            ::rdma_ack_cm_event(evt);
            return;
        }

        auto conn_iter = _connections.find(it->first);
        if (conn_iter == _connections.end()) {
            SPDK_ERRLOG(
              "ERROR: Received cm event %s with rdma cm id(%p) not found in connections\n",
              ::rdma_event_str(evt->event), it->first);
            ::rdma_ack_cm_event(evt);
            _cm_records.erase(it);

            return;
        }

        SPDK_INFOLOG(
          msg,
          "received rdma cm event '%s' on rdma cm id %p\n",
          ::rdma_event_str(evt->event),
          conn_iter->first);

        try {
            conn_iter->second->sock->process_event_directly(evt);
            ::rdma_ack_cm_event(evt);
            evt = nullptr;
        } catch (...) {
            ::rdma_ack_cm_event(evt);
            evt = nullptr;

            SPDK_ERRLOG(
              "ERROR: failed process cm event, will close the connection(rdma cm id: %p)\n",
              conn_iter->first);

            SPDK_NOTICELOG("Reomve the connection(id: %p)\n", conn_iter->first);
            close_connection(conn_iter->second.get());
        }

        if (evt) {
            ::rdma_ack_cm_event(evt);
        }
    }

    [[gnu::always_inline]] bool
    is_reach_max_send_wr(connection_record* conn, const size_t send_count) noexcept {
        return conn->unsignaled_posted_wr + send_count >= conn->sock->max_slient_wr() - 1;
    }

    auto send_request(std::function<::ibv_send_wr*(bool)> make_wr, connection_record* conn, const size_t n_wrs) {
        ::ibv_send_wr* head_wr{nullptr};
        if (_opts->ep->qp_sig_all) {
            head_wr = make_wr(true);
        } else {
            conn->should_signal = is_reach_max_send_wr(conn, n_wrs);
            head_wr = make_wr(conn->should_signal);
        }

        auto result = conn->sock->send(head_wr);
        if (!_opts->ep->qp_sig_all) {
            const auto posted = result ? socket::posted_prefix(head_wr, result->bad_wr, n_wrs) : n_wrs;
            if (posted && (head_wr->send_flags & IBV_SEND_SIGNALED)) {
                conn->unsignaled_posted_wr = posted - 1;
            } else {
                conn->unsignaled_posted_wr += posted;
            }
        }
        return result;
    }

    auto send_metadata_request(connection_record* conn, transport_data* request_data) {
        auto ret = send_request([this, conn, request_data] (bool should_signal) {
            return request_data->make_send_request([this, conn] () noexcept {
                conn->dispatch_id.inc_request_id();
                return conn->dispatch_id.value();
            }, should_signal);
        }, conn, request_data->meatdata_capacity());

        if (ret && !request_data->mark_bad_send(ret->bad_wr)) {
            ret->err = std::error_code{EIO, std::system_category()};
        }

        return ret;
    }

    auto send_read_request(connection_record* conn, transport_data* request_data) {
        auto ret = send_request([this, conn, request_data] (bool should_signal) {
            return request_data->make_read_request([this, conn] () noexcept {
                conn->dispatch_id.inc_request_id();
                return conn->dispatch_id.value();
            }, should_signal);
        }, conn, request_data->data_capacity());

        if (ret && !request_data->mark_bad_read(ret->bad_wr)) {
            ret->err = std::error_code{EIO, std::system_category()};
        }

        return ret;
    }

    static size_t immutable_payload_bytes(const google::protobuf::Message& message) {
        const auto* descriptor = message.GetDescriptor();
        const auto& type = descriptor->full_name();
        if (type != "osd.native_chunk_request" && type != "osd.native_chunk_reply") return 0;
        const auto* field = descriptor->FindFieldByName("data");
        if (!field) return 0;
        std::string scratch;
        return message.GetReflection()->GetStringReference(message, field, &scratch).size();
    }

    auto send_reply(rpc_task* task) {
        if (!task->reply_serialized) {
            const auto result = task->reply_status.value();
            SPDK_DEBUGLOG(msg, "send reply with status %s\n", string_status(result));
            reply_meta header{static_cast<std::underlying_type_t<status>>(result)};
            if (result != status::success) {
                task->response_data->serialize_data(&header);
            } else {
                auto bytes = task->rpc_ctrlr->take_response_bytes();
                // Registered response_data owns the encoded bytes after this call.
                task->response_data->serialize_data(&header, reply_meta_size, task->response_body.get(),
                                                    bytes.get());
                if (!task->response_data->split_source_bytes())
                    observability::observe_payload(observability::payload_stage::rdma_encode,
                        bytes ? bytes->size : immutable_payload_bytes(*task->response_body));
            }
            task->reply_serialized = true;
        }
        return send_metadata_request(task->conn.get(), task->response_data.get());
    }

    void make_response_data(rpc_task* task, status s) {
        task->reply_status = s;
        if (s != status::success) {
            SPDK_DEBUGLOG(msg, "task id is %d, status is not success\n", task->id);
            task->response_data = std::make_unique<transport_data>(
              task->id, reply_meta_size, _meta_pool, _data_pool);
            return;
        }

        const auto body_size = task->response_body->ByteSizeLong();
        const auto* attached = task->rpc_ctrlr->attached_response_bytes();
        if (task->conn->sock->split_frame_enabled() && attached && attached->dma_owner &&
            attached->size <= split_frame::max_payload_size && body_size <= UINT16_MAX &&
            sizeof(split_frame) + body_size <= _meta_pool->element_size() &&
            _data_pool->can_borrow(*attached->dma_owner, attached->dma_offset, attached->size)) {
            task->response_data = std::make_unique<transport_data>(task->id, body_size, _meta_pool, _data_pool);
            task->response_data->set_split_source(std::move(*task->rpc_ctrlr->take_response_bytes()));
            return;
        }
        auto response_size = reply_meta_size + body_size;
        if (const auto* bytes = task->rpc_ctrlr->attached_response_bytes()) {
            response_size += bytes->encoded_size();
            if (!task->conn->sock->split_frame_enabled())
                observability::observe_payload(observability::payload_stage::protocol_fallback, bytes->size);
        }
        SPDK_DEBUGLOG(msg, "task id is %d, status is success\n", task->id);
        task->response_data = std::make_unique<transport_data>(
          task->id, response_size, _meta_pool, _data_pool);
        if (!task->response_data->fits_pool_capacity()) {
            SPDK_WARNLOG("RDMA reply for task %u exceeds configured pool capacity" "\n", task->id);
            (void)task->rpc_ctrlr->take_response_bytes();
            task->response_body.reset();
            make_response_data(task, status::server_error);
            return;
        }
        if (!_reply_task_list.empty() || !task->response_data->is_ready()) {
            if (auto bytes = task->rpc_ctrlr->take_response_bytes()) {
                // At most eight staged payloads of up to 4 MiB per Shard.
                constexpr size_t max_staged_replies = 8;
                constexpr size_t max_staged_bytes = 4 * 1024 * 1024;
                if (_reply_task_list.size() >= max_staged_replies || bytes->size > max_staged_bytes) {
                    task->response_body.reset();
                    make_response_data(task, status::server_error);
                    return;
                }
                bytes->materialize(*task->response_body);
                observability::observe_payload(observability::payload_stage::rdma_staging, bytes->size);
            }
        }
    }

    void on_response(rpc_task* task) {
        auto dur = std::chrono::system_clock::now() - task->start_at;
        if (dur >= _opts->slow_method) {
            SPDK_WARNLOG(
              "slow rpc method detected, task id is %d, dur is %ldms\n",
              task->id, dur.count() / 1000 / 1000);
        }

        auto cur_thread = spdk_get_thread();
        if(_thread != cur_thread){
            SPDK_DEBUGLOG(msg, "current thread %lu, thread %lu\n", spdk_thread_get_id(cur_thread), spdk_thread_get_id(_thread));
            auto rc = ::spdk_thread_send_msg(_thread, on_rpc_done, task);
            if (rc != 0) {
                SPDK_ERRLOG("send msg failed, rc is %d, task id is %d\n", rc, task->id);
                throw std::runtime_error{"send msg failed"};
            }
        } else {
            handle_rpc_done(task);
        }
    }

    void dispatch_method(const request_meta& meta, std::unique_ptr<rpc_task> task, bool is_inlined = false) {
        std::string_view service_name{meta.service_name, meta.service_name_size};
        std::optional<status> err_status{std::nullopt};
        auto service_it = _services.find(service_name);
        if (service_it == _services.end()) {
            SPDK_ERRLOG(
              "ERROR: can not find service '%.*s'\n",
              meta.service_name_size,
              meta.service_name);
            err_status = status::service_not_found;
        }

        std::string_view method_name{meta.method_name, meta.method_name_size};
        service::method_descriptor_pointer method{nullptr};
        if (!err_status) {
            auto method_it = service_it->second->methods.find(method_name);
            if (method_it != service_it->second->methods.end()) {
                method = method_it->second;
            }
        }
        if (!method) {
            SPDK_ERRLOG(
              "ERROR: can not find method '%.*s'\n",
              meta.method_name_size,
              meta.method_name);
            if (!err_status) {
                err_status = status::method_not_found;
            }
        }

        SPDK_DEBUGLOG(
          msg,
          "request id %d, found service name: '%.*s', method name: '%.*s', %s => %s\n",
          task->id,
          meta.service_name_size,
          meta.service_name,
          meta.method_name_size,
          meta.method_name,
          task->conn->sock->local_address().c_str(),
          task->conn->sock->peer_address().c_str());

        if (err_status) {
            if (is_inlined) {
                auto rc = post_recv(task->conn.get(), task->recv_ctx);
                if (rc) {
                    SPDK_ERRLOG("ERROR: Post receive wr error, '%s'\n", rc->message().c_str());
                    close_connection(task->conn.get());
                    return;
                }
            }
            task->request_data.reset(nullptr);
            make_response_data(task.get(), *err_status);
            _reply_task_list.push_back(std::move(task));
            return;
        }

        task->request_body = std::unique_ptr<google::protobuf::Message>{
          service_it->second->data->GetRequestPrototype(method).New()};
        bool is_parsed{false};
        if (is_inlined) {
            auto* data = transport_data::read_inlined_content(task->recv_ctx);
            auto data_size = transport_data::read_inlined_content_length(task->recv_ctx);
            SPDK_DEBUGLOG(msg, "unserilaize inlined data, unserialized size is %d\n", data_size);
            is_parsed = task->request_body->ParseFromArray(data + request_meta_size, data_size);

            auto rc = post_recv(task->conn.get(), task->recv_ctx);
            if (rc) {
                SPDK_ERRLOG("ERROR: Post receive wr error, '%s'\n", rc->message().c_str());
                close_connection(task->conn.get());
                return;
            }
        } else {
            SPDK_DEBUGLOG(msg, "unserilaize no inlined data\n");
            is_parsed = task->request_data->unserialize_data(task->request_body.get(), request_meta_size);
        }

        task->response_body = std::unique_ptr<google::protobuf::Message>{
          service_it->second->data->GetResponsePrototype(method).New()};
        task->rpc_ctrlr = std::make_unique<rpc_controller>();
        task->rpc_ctrlr->attach_pd(task->conn->sock->pd());
        task->rpc_ctrlr->attach_connection(task->conn);
        task->rpc_ctrlr->attach_peer_address(task->conn->sock->peer_address());
        if (is_parsed && !is_inlined && task->request_data->is_split_request()) {
            auto payload = task->request_data->split_request_payload();
            is_parsed = payload && task->rpc_ctrlr->attach_payload(rpc_controller::direction::request,
                *task->request_body, std::move(*payload));
        }
        if (is_parsed) {
            const auto bytes = immutable_payload_bytes(*task->request_body);
            observability::observe_payload(observability::payload_stage::rpc_decode, bytes);
            if (!task->conn->sock->split_frame_enabled())
                observability::observe_payload(observability::payload_stage::protocol_fallback, bytes);
        }
        task->request_data.reset(nullptr);
        if (not is_parsed) {
            SPDK_ERRLOG("ERROR: Unserialize request body failed\n");
            make_response_data(task.get(), status::bad_request_body);
            _reply_task_list.push_back(std::move(task));

            return;
        }

        auto* task_ptr = task.get();
        task->done = google::protobuf::NewCallback(this, &server::on_response, task_ptr);
        SPDK_DEBUGLOG(
          msg,
          "emplace task of server id %ld to _on_fligh_tasks, core id %d\n",
          task_ptr->server_id, ::spdk_env_get_current_core());
        _on_fligh_tasks.emplace(task_ptr->server_id, std::move(task));
        service_it->second->data->CallMethod(
          method,
          task_ptr->rpc_ctrlr.get(),
          task_ptr->request_body.get(),
          task_ptr->response_body.get(),
          task_ptr->done);
    }

    int handle_rpc_reply() {
        if (_reply_task_list.empty()) {
            return SPDK_POLLER_IDLE;
        }

        if (!try_send_reply(*_reply_task_list.front())) return SPDK_POLLER_IDLE;
        _reply_task_list.pop_front();
        return SPDK_POLLER_BUSY;
    }

    bool try_send_reply(rpc_task& task) {
        if (task.conn->sock->is_closed()) return true;
        if (!task.reply_status || !task.response_data->is_ready()) return false;

        auto err = send_reply(&task);
        if (err) {
            if (err->err.value() == ENOMEM) return false;

            SPDK_ERRLOG("Send reply of task %u failed: %s\n", task.id, err->err.message().c_str());
            close_connection(task.conn.get());
            return true;
        }

        // A posted reply remains a remote READ source until peer release or QP destruction.
        auto& record = task.conn->rpc_tasks[task.id];
        record.receiving = nullptr;
        record.sent_reply = std::move(task.response_data);
        return true;
    }

    int handle_rdma_read_task() {

        if (_read_task_list.empty()) {
            return SPDK_POLLER_IDLE;
        }

        auto& task = _read_task_list.front();
        if (task->conn->sock->is_closed()) {
            _read_task_list.pop_front();
            return SPDK_POLLER_BUSY;
        }
        const bool read_complete = task->request_data->is_rdma_read_complete();
        if (is_timeout(task.get())) {
            if (!read_complete)
                close_connection(task->conn.get());
            else
                handle_timeout_task(std::move(task));
            _read_task_list.pop_front();
            return SPDK_POLLER_BUSY;
        }

        if (!read_complete) {
            return SPDK_POLLER_IDLE;
        }

        SPDK_DEBUGLOG(msg, "exec rpc of id %d\n", task->id);
        auto req_meta = task->request_data->read_request_meta();
        dispatch_method(req_meta, std::move(task));
        _read_task_list.pop_front();

        return SPDK_POLLER_BUSY;
    }

    int handle_rpc_task() {

        if (_task_list.empty()) {
            return SPDK_POLLER_IDLE;
        }

        auto& task = _task_list.front();
        if (task->conn->sock->is_closed()) {
            _task_list.pop_front();
            return SPDK_POLLER_BUSY;
        }
        if (is_timeout(task.get())) {
            // A partially submitted READ chain has no final completion tag.
            // Destroy its QP before recycling the already posted destinations.
            if (task->request_data->has_partial_read())
                close_connection(task->conn.get());
            else
                handle_timeout_task(std::move(task));
            _task_list.pop_front();
            return SPDK_POLLER_BUSY;
        }

        if (not task->request_data->is_metadata_complete()) {
            SPDK_DEBUGLOG(msg, "rpc task %d, metadata is not complete\n", task->id);
            return SPDK_POLLER_IDLE;
        }

        if (!task->request_data->fits_pool_capacity()) {
            task->request_data.reset();
            make_response_data(task.get(), status::bad_request_body);
            _reply_task_list.push_back(std::move(task));
            _task_list.pop_front();
            return SPDK_POLLER_BUSY;
        }

        if (not task->request_data->is_ready()) {
            if (!task->request_data->has_partial_read() &&
                !task->request_data->payload_capacity_available()) {
                constexpr auto payload_wait_budget = std::chrono::milliseconds{10};
                const auto now = std::chrono::steady_clock::now();
                if (!task->payload_wait_until)
                    task->payload_wait_until = now + payload_wait_budget;
                if (now < *task->payload_wait_until)
                    return SPDK_POLLER_IDLE;
                SPDK_WARNLOG("Reject RDMA request %u: payload capacity wait expired, bytes=%zu\n",
                             task->id, task->request_data->serilaized_size());
                task->request_data.reset();
                make_response_data(task.get(), status::server_error);
                if (!try_send_reply(*task))
                    _reply_task_list.push_back(std::move(task));
                _task_list.pop_front();
                return SPDK_POLLER_BUSY;
            }
            SPDK_DEBUGLOG(msg, "rpc task %d, transport data is not complete\n", task->id);
            return SPDK_POLLER_IDLE;
        }

        SPDK_DEBUGLOG(msg, "post read wr of task %d\n", task->id);
        auto rc = send_read_request(task->conn.get(), task->request_data.get());
        if (rc and rc->err.value() == ENOMEM) {
            SPDK_NOTICELOG(
              "Post the read wr of request %d return enomem\n",
              task->id);
            return SPDK_POLLER_IDLE;
        }

        if (rc) {
            SPDK_ERRLOG(
              "ERROR: Post read request of rpc task '%d' error, '%s'\n",
              task->id, rc->err.message().c_str());
            close_connection(task->conn.get());
            _task_list.pop_front();
            return SPDK_POLLER_BUSY;
        }
        if (task->request_data->is_split_request())
            task->conn->split_reads.push_back(task->request_data.get());
        _read_task_list.push_back(std::move(task));
        _task_list.pop_front();
        return SPDK_POLLER_BUSY;
    }

    bool handle_cqe(const std::shared_ptr<connection_record>& conn, const ::ibv_wc* cqe) {
        if (conn->sock->is_closed()) return true;

        switch (cqe->opcode) {
        case ::IBV_WC_SEND: {
            return false;
        }
        case ::IBV_WC_RDMA_READ:
            if (!conn->split_reads.empty() && conn->split_reads.front()->split_read_wr_id() == cqe->wr_id) {
                conn->split_reads.front()->complete_split_read();
                conn->split_reads.pop_front();
            }
            return true;
        case ::IBV_WC_RECV: {
            auto it = conn->recv_ctx_map.find(cqe->wr_id);
            if (it == conn->recv_ctx_map.end()) {
                SPDK_DEBUGLOG(msg, "conn->recv_ctx_map.size(): %lu\n", conn->recv_ctx_map.size());
                SPDK_ERRLOG(
                  "ERROR: Cant find the receive context of wr id '%s'\n",
                  work_request_id::fmt(cqe->wr_id).c_str());
                close_connection(conn.get());
                return true;
            }

            auto recv_ctx = it->second;
            if (cqe->byte_len > recv_ctx->sge.length) {
                close_connection(conn.get());
                return true;
            }
            const std::span<const char> received{recv_ctx->data, cqe->byte_len};
            if (split_frame::identifies(received)) return handle_split_request(conn, recv_ctx, received);
            auto task_id = transport_data::read_correlation_index(recv_ctx);
            bool is_new_task = transport_data::is_new(recv_ctx);
            bool is_inlined = transport_data::is_inlined(recv_ctx);
            bool is_no_content = transport_data::is_no_content(recv_ctx);
            SPDK_DEBUGLOG(
              msg,
              "handle cqe of wr id %s on rdma cm id %p, is no content: %d, "
              "is new task: %d, is inlined: %d, serial_no: %d, metadata_count: %d\n",
              work_request_id::fmt(cqe->wr_id).c_str(), conn->sock->id(), is_no_content,
              is_new_task, is_inlined, transport_data::read_serial_no(recv_ctx),
              transport_data::read_metacount(recv_ctx));

            if (is_no_content) {
                task_id = ::be32toh(cqe->imm_data);
                SPDK_DEBUGLOG(msg, "free message cqe on task id %d\n", task_id);
                SPDK_INFOLOG(msg, "RPC task of id %d done\n", task_id);
                auto rc = post_recv(conn.get(), recv_ctx);
                if (rc) {
                    SPDK_ERRLOG("ERROR: Post receive wr error, '%s'\n", rc->message().c_str());
                    close_connection(conn.get());
                }
                auto record = conn->rpc_tasks.find(task_id);
                if (record != conn->rpc_tasks.end() && record->second.sent_reply) {
                    if (const auto bytes = record->second.sent_reply->split_source_bytes())
                        observability::observe_rdma_zero_copy_read(bytes);
                    conn->rpc_tasks.erase(record);
                }
                return true;
            }

            SPDK_DEBUGLOG(msg, "cqe on task id %d\n", task_id);
            auto task_it = conn->rpc_tasks.find(task_id);

            if (is_new_task or is_inlined) {
                if (task_it != conn->rpc_tasks.end()) {
                    SPDK_ERRLOG("Duplicate active RDMA RPC id %u\n", task_id);
                    close_connection(conn.get());
                    return true;
                }
                // Leave existing RPCs and their release notifications able to drain.
                const auto queued = _task_list.size() + _read_task_list.size() +
                    _on_fligh_tasks.size() + _reply_task_list.size();
                if (queued >= _opts->metadata_memory_pool_capacity) {
                    SPDK_WARNLOG("RDMA shard RPC backlog exhausted; closing overloaded connection" "\n");
                    close_connection(conn.get());
                    return true;
                }
                SPDK_DEBUGLOG(msg, "new rpc task with correlation index %d\n", task_id);
                auto task = std::make_unique<rpc_task>(_task_id_gen++, task_id, conn);
                task->this_server = this; // FIXME: The server pointed to by this may have been destructed at access time.

                if (_is_terminated) {
                    make_response_data(task.get(), status::terminating);
                    _reply_task_list.push_back(std::move(task));
                    return true;
                }

                if (is_inlined) {
                    auto* inlined_data = transport_data::read_inlined_content(recv_ctx);
                    auto meta = load_request_meta(inlined_data);
                    SPDK_DEBUGLOG(
                      msg,
                      "[%d] parsed rpc meta, task id is %d, service name is %.*s, method name is %.*s\n",
                      ::spdk_env_get_current_core(),
                      task->id,
                      meta.service_name_size,
                      meta.service_name,
                      meta.method_name_size,
                      meta.method_name);
                    task->recv_ctx = recv_ctx;
                    conn->rpc_tasks.try_emplace(task_id);
                    dispatch_method(meta, std::move(task), true);

                    return true;
                }

                SPDK_DEBUGLOG(msg, "created request_data for task id %d\n", task->id);
                task->request_data = std::make_unique<transport_data>(_data_pool);
                auto [it, _] = conn->rpc_tasks.emplace(task_id, active_rpc{task.get(), {}});
                task_it = it;
                _task_list.push_back(std::move(task));
            } else if (task_it == conn->rpc_tasks.end() || !task_it->second.receiving) {
                SPDK_NOTICELOG("rpc task with id %d has been set to timeout state, going to skip this transferred data\n", task_id);
                auto rc = post_recv(conn.get(), recv_ctx);
                if (rc) {
                    SPDK_ERRLOG("ERROR: Post receive wr error, '%s'\n", rc->message().c_str());
                    close_connection(conn.get());
                }

                return true;
            }

            SPDK_DEBUGLOG(msg, "handle rpc task with id %d, _task_list size is %lu\n", task_id, _task_list.size());
            auto* task = task_it->second.receiving;
            task->request_data->from_net_context(recv_ctx);
            if (task->request_data->is_metadata_complete()) task_it->second.receiving = nullptr;

            auto rc = post_recv(conn.get(), recv_ctx);
            if (rc) {
                SPDK_ERRLOG("ERROR: Post receive wr error, '%s'\n", rc->message().c_str());
                close_connection(conn.get());
            }

            return true;
        }
        default:
            return true;
        }
    }

    bool handle_split_request(const std::shared_ptr<connection_record>& conn,
                              memory_pool<ibv_recv_wr>::net_context* recv_ctx, std::span<const char> received) {
        const auto frame = conn->sock->split_frame_enabled() ? split_frame::decode(received) : std::nullopt;
        if (!frame || frame->metadata_size < request_meta_size || conn->rpc_tasks.contains(frame->correlation) ||
            _task_list.size() + _read_task_list.size() + _on_fligh_tasks.size() + _reply_task_list.size() >=
                _opts->metadata_memory_pool_capacity) {
            close_connection(conn.get());
            return true;
        }
        const auto metadata = received.subspan(sizeof(split_frame));
        const auto rpc = load_request_meta(metadata.data());
        if (rpc.data_size != metadata.size() - request_meta_size ||
            rpc.service_name_size > max_rpc_meta_string_size || rpc.method_name_size > max_rpc_meta_string_size ||
            std::string_view(rpc.service_name, rpc.service_name_size) != "rpc_service_osd" ||
            std::string_view(rpc.method_name, rpc.method_name_size) != "process_native_chunk") {
            close_connection(conn.get());
            return true;
        }
        auto task = std::make_unique<rpc_task>(_task_id_gen++, frame->correlation, conn);
        task->this_server = this;
        conn->rpc_tasks.try_emplace(task->id);
        if (_is_terminated) {
            make_response_data(task.get(), status::terminating);
            _reply_task_list.push_back(std::move(task));
        } else {
            task->request_data = std::make_unique<transport_data>(_data_pool);
            task->request_data->set_split_destination(*frame, metadata, true);
            _task_list.push_back(std::move(task));
        }
        if (post_recv(conn.get(), recv_ctx)) close_connection(conn.get());
        return true;
    }

    int handle_stop_timeout() {
        // Dispatched tasks own request buffers until the service callback.
        // A transport drain deadline can discard queued work, never those buffers.
        if (!_on_fligh_tasks.empty() ||
            (!is_all_tasks_done() && std::chrono::system_clock::now() < _stop_ctx->timeout_at)) {
            return SPDK_POLLER_IDLE;
        }

        for (auto& [id, connection] : _connections) {
            release_connection_buffers(*connection);
        }
        _task_list.clear();
        _read_task_list.clear();
        _reply_task_list.clear();
        _connections.clear();
        _cqe_dispatch_map.clear();
        _cm_records.clear();
        _listener.reset();

        _rdma_server_cm_poller.unregister_poller();
        _rdma_server_io_poller.unregister_poller();
        _rdma_server_drain_poller.unregister_poller();
        SPDK_NOTICELOG("RDMA server CM, I/O and drain pollers unregistered\n");

        _meta_pool->close();
        _data_pool->close();
        _stop_finished = true;

        if (_stop_ctx->on_stop_cb) {
            try {
                (_stop_ctx->on_stop_cb.value())();
            } catch (const std::exception& e) {
                SPDK_ERRLOG("Caught exception when executing callback on stopping rpc server: %s\n", e.what());
            }
        }

        return SPDK_POLLER_IDLE;
    }

public:

    /*
     * =======================================================================
     * spdk callbacks
     * =======================================================================
     */

    static void on_start(void* arg) {
        auto* this_server = reinterpret_cast<server*>(arg);
        this_server->handle_start();
    }

    static void on_stop(void* arg) {
        auto* ctx = reinterpret_cast<stop_context*>(arg);
        ctx->this_server->handle_stop(std::unique_ptr<stop_context>{ctx});
    }

    static void on_add_service(void* arg) {
        auto* ctx = reinterpret_cast<add_service_ctx*>(arg);
        ctx->this_server->handle_add_service(std::unique_ptr<add_service_ctx>{ctx});
    }

    static void on_rpc_done(void* arg) {
        auto* task = reinterpret_cast<rpc_task*>(arg);
        task->this_server->handle_rpc_done(task);
    }

    static int rdma_server_cm_poller(void* arg) {
        auto* this_server = reinterpret_cast<server*>(arg);
        return this_server->handle_ib_cm_event_poll();
    }

    static int rdma_server_io_poller(void* arg) {
        auto* self = static_cast<server*>(arg);
        bool busy = self->handle_cq_poll() == SPDK_POLLER_BUSY;
        // Advance ready requests immediately after CQ dispatch, while retaining
        // queues for incomplete metadata, RDMA READ, and send backpressure.
        auto advance = [self, &busy](auto& queue, auto process_front) {
            constexpr size_t task_budget = 8;
            const auto count = std::min<size_t>(task_budget, queue.size());
            for (size_t i = 0; i < count; ++i) {
                if ((self->*process_front)() == SPDK_POLLER_BUSY) {
                    busy = true;
                } else {
                    // Keep ownership and retry state intact. A request waiting
                    // for metadata, RDMA READ, or send credits cannot block a peer.
                    queue.splice(queue.end(), queue, queue.begin());
                }
            }
        };
        advance(self->_task_list, &server::handle_rpc_task);
        advance(self->_read_task_list, &server::handle_rdma_read_task);
        advance(self->_reply_task_list, &server::handle_rpc_reply);
        return busy ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;
    }

    static int rdma_server_drain_poller(void* arg) {
        auto* this_server = reinterpret_cast<server*>(arg);
        return this_server->handle_stop_timeout();
    }

public:

    /*
     * =======================================================================
     * class callbacks
     * =======================================================================
     */

    void handle_start() {
        _rdma_server_cm_poller.register_poller(rdma_server_cm_poller, this, 0, "rdma_server_cm_poller");
        _rdma_server_io_poller.register_poller(rdma_server_io_poller, this, 0, "rdma_server_io_poller");
        SPDK_INFOLOG(msg, "Rpc server started\n");
    }

    void handle_stop(std::unique_ptr<stop_context> ctx) {
        if (_is_terminated) {
            if (ctx && ctx->on_stop_cb) {
                if (_stop_finished) (*ctx->on_stop_cb)();
                else _stop_ctx->on_stop_cb = std::move(ctx->on_stop_cb);
            }
            return;
        }
        _stop_ctx = ctx ? std::move(ctx) : std::make_unique<stop_context>();
        _stop_ctx->timeout_at = std::chrono::system_clock::now() + _opts->shutdown_timeout;
        _is_terminated = true;
        SPDK_NOTICELOG("Start stop the rpc server\n");
        _rdma_server_drain_poller.register_poller(rdma_server_drain_poller, this, 0, "rdma_server_drain_poller");
    }

    void handle_add_service(std::unique_ptr<add_service_ctx> ctx) {
        auto* p = ctx->service_ptr;
        auto descriptor = const_cast<google::protobuf::ServiceDescriptor*>(p->GetDescriptor());
        auto service_val = std::make_shared<service>(p, descriptor);
        _services.emplace(service_val->descriptor->name(), service_val);
    }

    void handle_rpc_done(rpc_task* task) {
        auto it = _on_fligh_tasks.find(task->server_id);
        if (it == _on_fligh_tasks.end()) {
            SPDK_ERRLOG(
              "ERROR: Cant find the task record of server id %ld, core id %d\n",
              task->server_id, ::spdk_env_get_current_core());
            return;
        }

        if (task->conn->sock->is_closed()) {
            _on_fligh_tasks.erase(it);
            return;
        }

        if (task->rpc_ctrlr->Failed()) {
            SPDK_ERRLOG("ERROR: Exec rpc failed: %s\n", task->rpc_ctrlr->ErrorText().c_str());
            make_response_data(task, status::server_error);
        } else {
            SPDK_INFOLOG(
              msg,
              "Making rpc response body of request id %d\n",
              task->id);
            make_response_data(task, status::success);
        }

        auto completed = std::move(it->second);
        _on_fligh_tasks.erase(it);
        if ((!_reply_task_list.empty() && !completed->response_data->is_inlined()) ||
            !try_send_reply(*completed))
            _reply_task_list.push_back(std::move(completed));
    }

    int handle_ib_cm_event_poll() {
        _dev->process_ib_event();
        auto evt = _channel.poll();
        if (not evt) { return SPDK_POLLER_IDLE; }

        SPDK_INFOLOG(
          msg,
          "receive rdma cm event: %s, cm id: %p\n",
          ::rdma_event_str(evt->event), evt->id);

        switch (evt->event) {
        case ::RDMA_CM_EVENT_CONNECT_REQUEST: {
            handle_connect_request(evt);
            break;
        }

        case ::RDMA_CM_EVENT_ESTABLISHED: {
            handle_connection_established(evt);
            break;
        }

        default:
            /*
             * The rdma_ack_cm_event(evt) call was moved into handle_other_cm_event()
             * Otherwise, calling rdma_destroy_id() without rdma_ack_cm_event() first causes deadlock
             */
            handle_other_cm_event(evt);
            break;
        }

        return SPDK_POLLER_BUSY;
    }

    int handle_cq_poll() {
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
        work_request_id::dispatch_id_type dis_id{};
        for (int i{0}; i < rc; ++i) {
            cqe = &(_wcs[i]);
            if (cqe->status == ::IBV_WC_SUCCESS && cqe->opcode != ::IBV_WC_RECV && cqe->opcode != ::IBV_WC_RDMA_READ) {
                continue;
            }

            dis_id = work_request_id::dispatch_id(cqe->wr_id);
            auto dispatch_it = _cqe_dispatch_map.find(dis_id);
            if (dispatch_it == _cqe_dispatch_map.end()) {
                continue;
            }

            auto conn = dispatch_it->second;
            if (cqe->status != ::IBV_WC_SUCCESS) {
                SPDK_ERRLOG(
                  "ERROR: Got error wc, wc.vendor_err=%u, wc.status=%s\n",
                  cqe->vendor_err, socket::wc_status_name(cqe->status).c_str());
                close_connection(conn.get());
                continue;
            }

            handle_cqe(conn, cqe);
        }

        return SPDK_POLLER_BUSY;
    }

public:

    /*
     * =======================================================================
     * public methods
     * =======================================================================
     */

    void create_listener(uint16_t port) {
        _opts->port = port;
        endpoint ep{_opts->bind_address, _opts->port};
        SPDK_INFOLOG(msg, "start listening on %s:%d\n", _opts->bind_address.c_str(), _opts->port);
        ep.passive = true;
        _listener = std::make_unique<socket>(ep, *_pd, _channel.value(), false);
    }
    void start() {
        auto ec = _listener->listen(_opts->listen_backlog);
        if (ec) {
            SPDK_ERRLOG(
              "listen on %s:%d error: %s\n",
              _opts->bind_address.c_str(),
              _opts->port,
              ec->message().c_str());
            throw std::runtime_error{"server listen error"};
        }
        SPDK_INFOLOG(msg, "Start listening...\n");
        if (::spdk_get_thread() == _thread) {
            handle_start();
            return;
        }
        auto rc = ::spdk_thread_send_msg(_thread, on_start, this);
        if (rc != 0) {
            SPDK_ERRLOG("ERROR: Send msg to thread error, %s\n", ::spdk_strerror(rc));
            throw std::runtime_error{"start rpc server failed"};
        }
    }

    void stop(std::optional<std::function<void()>>&& cb = std::nullopt) {
        auto ctx = std::make_unique<stop_context>(stop_context{this, std::move(cb)});
        if (::spdk_get_thread() == _thread) {
            handle_stop(std::move(ctx));
            return;
        }
        auto rc = ::spdk_thread_send_msg(_thread, on_stop, ctx.get());
        if (rc == 0) ctx.release();
        if (rc != 0) {
            SPDK_ERRLOG("ERROR: Send msg to thread error, %s\n", ::spdk_strerror(rc));
            throw std::runtime_error{"stop rpc server failed"};
        }
    }

    void add_service(service::pointer p) {
        auto ctx = std::make_unique<add_service_ctx>(add_service_ctx{p, this});
        if (::spdk_get_thread() == _thread) {
            handle_add_service(std::move(ctx));
            return;
        }
        auto rc = ::spdk_thread_send_msg(_thread, on_add_service, ctx.get());
        if (rc == 0) ctx.release();
        if (rc != 0) {
            SPDK_ERRLOG("ERROR: Send msg to thread error, %s\n", ::spdk_strerror(rc));
            throw std::runtime_error{"add service failed"};
        }
    }

    std::string listen_address() noexcept {
        return _opts->bind_address;
    }

    uint16_t listen_port() noexcept {
        return _opts->port;
    }

public:

    static void process_ib_event(::ibv_context* context, ::ibv_async_event* event) {
        SPDK_DEBUGLOG(
          msg, "received ib event(%s) on %s\n",
          ::ibv_event_type_str(event->event_type),
          ::ibv_get_device_name(context->device));

        switch (event->event_type) {
        case ::IBV_EVENT_CQ_ERR:
            SPDK_ERRLOG(
              "ERROR: Received ib event(IBV_EVENT_QP_FATAL: %s) on %s, cq is %p, "
              "may the opts 'msg_rdma_cq_num_entries' is too small",
              ::ibv_event_type_str(event->event_type),
              ::ibv_get_device_name(context->device),
              event->element.cq);
            break;
        case ::IBV_EVENT_QP_FATAL:
            SPDK_ERRLOG(
              "ERROR: Received ib event(IBV_EVENT_QP_FATAL: %s) on %s, qp is %p\n",
              ::ibv_event_type_str(event->event_type),
              ::ibv_get_device_name(context->device),
              event->element.qp);
            break;
        case ::IBV_EVENT_QP_LAST_WQE_REACHED:
            // SRQ-only event, not used currently
            break;
        case ::IBV_EVENT_SQ_DRAINED: {
            // QP may or may not be in error state when this event is sent
            auto sock = reinterpret_cast<socket*>(
              event->element.qp->qp_context);
            auto state = sock->update_qp_attr();

            if (state == IBV_QPS_ERR) {
                SPDK_ERRLOG("qp error, will close connection\n");
            }

            break;
        }

        case ::IBV_EVENT_QP_REQ_ERR:
	    case ::IBV_EVENT_QP_ACCESS_ERR:
	    case ::IBV_EVENT_COMM_EST:
	    case ::IBV_EVENT_PATH_MIG:
	    case ::IBV_EVENT_PATH_MIG_ERR:
        case ::IBV_EVENT_WQ_FATAL:
	    case ::IBV_EVENT_DEVICE_FATAL:
	    case ::IBV_EVENT_PORT_ACTIVE:
	    case ::IBV_EVENT_PORT_ERR:
	    case ::IBV_EVENT_LID_CHANGE:
	    case ::IBV_EVENT_PKEY_CHANGE:
	    case ::IBV_EVENT_SM_CHANGE:
	    case ::IBV_EVENT_SRQ_ERR:
	    case ::IBV_EVENT_SRQ_LIMIT_REACHED:
	    case ::IBV_EVENT_CLIENT_REREGISTER:
	    case ::IBV_EVENT_GID_CHANGE:
            SPDK_ERRLOG(
              "received ib event(%s) on %s\n",
              ::ibv_event_type_str(event->event_type),
              ::ibv_get_device_name(context->device));
            break;
        }
    }

private:

    ::spdk_thread* _thread{nullptr};
    bool _is_terminated{false};
    bool _stop_finished{false};
    std::shared_ptr<options> _opts{nullptr};
    std::shared_ptr<device> _dev{nullptr};
    std::unique_ptr<protection_domain> _pd{nullptr};
    std::shared_ptr<completion_queue> _cq{nullptr};
    std::unique_ptr<socket> _listener{nullptr};
    utils::simple_poller _rdma_server_cm_poller{};
    utils::simple_poller _rdma_server_io_poller{};
    utils::simple_poller _rdma_server_drain_poller{};
    std::unordered_map<::rdma_cm_id*, std::unique_ptr<socket>> _cm_records{};
    connection_id::serial_type _serial{0};
    work_request_id::connection_id_type _cq_dispatch_id{1};
    std::unordered_map<::rdma_cm_id*, std::shared_ptr<connection_record>> _connections{};
    std::unordered_map<work_request_id::dispatch_id_type, std::shared_ptr<connection_record>> _cqe_dispatch_map{};
    std::unique_ptr<::ibv_wc[]> _wcs{nullptr};
    std::unordered_map<std::string_view, std::shared_ptr<service>> _services{};

    int _sock_id{SPDK_ENV_SOCKET_ID_ANY};
    std::shared_ptr<memory_pool<::ibv_send_wr>> _meta_pool{nullptr};
    std::shared_ptr<memory_pool<::ibv_send_wr>> _data_pool{nullptr};
    std::shared_ptr<memory_pool<::ibv_recv_wr>> _recv_pool{nullptr};
    std::list<std::unique_ptr<rpc_task>> _task_list{};
    std::list<std::unique_ptr<rpc_task>> _read_task_list{};
    std::unordered_map<rpc_task::server_id_type, std::unique_ptr<rpc_task>> _on_fligh_tasks{};
    std::list<std::unique_ptr<rpc_task>> _reply_task_list{};

    event_channel _channel{};
    rpc_task::server_id_type _task_id_gen{0};
    std::unique_ptr<stop_context> _stop_ctx{nullptr};
};

} // namespace rdma
} // namespace msg
