// SPDX-License-Identifier: MulanPSL-2.0
#include "transport/rdma/client.h"

#include <google/protobuf/descriptor.h>
#include <google/protobuf/descriptor.pb.h>
#include <google/protobuf/service.h>
#include <google/protobuf/wrappers.pb.h>
#undef ibv_reg_mr

#include <cassert>

#define require(cond) do { if (!(cond)) { std::fprintf(stderr, "CHECK FAILED at line %d: %s\n", __LINE__, #cond); std::_Exit(2); } } while (0)
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

struct spdk_mempool {
    std::vector<void*> objects;
    std::vector<void*> available;
};

namespace {
int mock_async_fd = -1;
int mock_post_send_rc = 0;
size_t mock_reg_counter = 0;
ibv_device mock_dev{};
verbs_context mock_verbs_ctx{};
ibv_pd mock_pd{};
ibv_cq mock_cq{};
ibv_qp mock_qp{};
sockaddr_in mock_addr{};
rdma_addrinfo mock_ai{};
rdma_event_channel mock_channel{};

int mock_query_port(ibv_context*, uint8_t, ibv_port_attr* attr) {
    std::memset(attr, 0, sizeof(*attr));
    attr->state = IBV_PORT_ACTIVE;
    attr->link_layer = IBV_LINK_LAYER_ETHERNET;
    attr->gid_tbl_len = 1;
    return 0;
}

int mock_query_device_ex(ibv_context*, const ibv_query_device_ex_input*, ibv_device_attr_ex* attr, size_t) {
    std::memset(attr, 0, sizeof(*attr));
    attr->orig_attr.phys_port_cnt = 1;
    attr->orig_attr.max_qp_wr = 128;
    attr->orig_attr.max_sge = 16;
    return 0;
}

int mock_post_send(ibv_qp*, ibv_send_wr* wr, ibv_send_wr** bad) {
    if (mock_post_send_rc != 0) {
        if (bad) *bad = wr;
        return mock_post_send_rc;
    }
    return 0;
}

int mock_post_recv(ibv_qp*, ibv_recv_wr*, ibv_recv_wr**) { return 0; }
int mock_poll_cq(ibv_cq*, int, ibv_wc*) { return 0; }

void init_mock_rdma() {
    if (mock_async_fd >= 0) return;
    mock_async_fd = ::open("/dev/null", O_RDONLY);
    std::memset(&mock_dev, 0, sizeof(mock_dev));
    std::strncpy(mock_dev.name, "mock0", sizeof(mock_dev.name) - 1);

    std::memset(&mock_verbs_ctx, 0, sizeof(mock_verbs_ctx));
    mock_verbs_ctx.sz = sizeof(mock_verbs_ctx);
        mock_verbs_ctx.context.device = &mock_dev;
    mock_verbs_ctx.context.async_fd = mock_async_fd;
    mock_verbs_ctx.context.ops.post_send = mock_post_send;
    mock_verbs_ctx.context.ops.post_recv = mock_post_recv;
    mock_verbs_ctx.context.ops.poll_cq = mock_poll_cq;
    mock_verbs_ctx.context.abi_compat = __VERBS_ABI_IS_EXTENDED;
    mock_verbs_ctx.query_device_ex = mock_query_device_ex;

    mock_pd.context = &mock_verbs_ctx.context;
    mock_cq.context = &mock_verbs_ctx.context;
    mock_qp.context = &mock_verbs_ctx.context;
    mock_qp.pd = &mock_pd;
    mock_qp.send_cq = &mock_cq;
    mock_qp.recv_cq = &mock_cq;

    mock_addr.sin_family = AF_INET;
    mock_addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    mock_addr.sin_port = htons(12345);
    std::memset(&mock_ai, 0, sizeof(mock_ai));
    mock_ai.ai_family = AF_INET;
    mock_ai.ai_src_addr = reinterpret_cast<sockaddr*>(&mock_addr);
    mock_ai.ai_src_len = sizeof(mock_addr);
    mock_ai.ai_dst_addr = reinterpret_cast<sockaddr*>(&mock_addr);
    mock_ai.ai_dst_len = sizeof(mock_addr);
}

struct counting_closure final : google::protobuf::Closure {
    int calls = 0;
    std::function<void()> hook;
    void Run() override {
        ++calls;
        if (hook) hook();
    }
};

std::shared_ptr<msg::rdma::client::options> make_opts(std::chrono::system_clock::duration rpc_timeout) {
    auto opts = std::make_shared<msg::rdma::client::options>();
    opts->ep = std::make_unique<msg::rdma::endpoint>(std::string("127.0.0.1"), static_cast<uint16_t>(12345));
    opts->ep->device_name = "mock0";
    opts->ep->cq_num_entries = 16;
    opts->ep->max_send_wr = 16;
    opts->ep->max_recv_wr = 16;
    opts->ep->max_send_sge = 4;
    opts->ep->max_recv_sge = 4;
    opts->metadata_memory_pool_capacity = 8;
    opts->metadata_memory_pool_element_size = 4096;
    opts->data_memory_pool_capacity = 4;
    opts->data_memory_pool_element_size = 4096;
    opts->per_post_recv_num = 2;
    opts->poll_cq_batch_size = 4;
    opts->rpc_batch_size = 8;
    opts->rpc_timeout = rpc_timeout;
    opts->shutdown_timeout = std::chrono::seconds(0);
    return opts;
}

std::unique_ptr<msg::rdma::socket> make_socket(msg::rdma::protection_domain& pd) {
    auto* id = new rdma_cm_id{};
    id->verbs = &mock_verbs_ctx.context;
    id->pd = &mock_pd;
    id->qp = &mock_qp;
    id->channel = &mock_channel;
    std::memcpy(&id->route.addr.src_addr, &mock_addr, sizeof(mock_addr));
    std::memcpy(&id->route.addr.dst_addr, &mock_addr, sizeof(mock_addr));
    return std::make_unique<msg::rdma::socket>(id, &mock_cq, pd);
}

std::unique_ptr<msg::rdma::client::connection::rpc_request> make_request(
  int key,
  const google::protobuf::MethodDescriptor* method,
  msg::rpc_controller* ctrlr,
  google::protobuf::BytesValue* req_msg,
  google::protobuf::BytesValue* resp_msg,
  google::protobuf::Closure* done) {
    auto meta = std::make_unique<char[]>(msg::rdma::request_meta_size);
    auto m = msg::rdma::make_request_meta(method->service()->name(), method->name(), 0);
    msg::rdma::store_request_meta(meta.get(), m);
    return std::make_unique<msg::rdma::client::connection::rpc_request>(
      key, method, ctrlr, req_msg, resp_msg, done, std::move(meta), nullptr, 0);
}

const google::protobuf::MethodDescriptor* get_test_method() {
    static const google::protobuf::MethodDescriptor* cached = [] {
        auto* pool = google::protobuf::DescriptorPool::internal_generated_pool();
        (void)pool;
        static google::protobuf::DescriptorPool custom_pool;
        google::protobuf::FileDescriptorProto file;
        file.set_name("busy_list_test.proto");
        file.set_package("test");
        auto* msg = file.add_message_type();
        msg->set_name("Empty");
        auto* svc = file.add_service();
        svc->set_name("TestSvc");
        auto* m = svc->add_method();
        m->set_name("Ping");
        m->set_input_type(".test.Empty");
        m->set_output_type(".test.Empty");
        const auto* fd = custom_pool.BuildFile(file);
        return fd->service(0)->method(0);
    }();
    return cached;
}

bool run_in_child(const char* name, std::function<void()> fn) {
    std::fflush(nullptr);
    const pid_t pid = ::fork();
    require(pid >= 0);
    if (pid == 0) {
        fn();
        std::_Exit(0);
    }
    int status = 0;
    require(::waitpid(pid, &status, 0) == pid);
    if (WIFSIGNALED(status)) {
        std::fprintf(stderr, "FAIL %s: killed by signal %d\n", name, WTERMSIG(status));
        std::fflush(stderr);
        return false;
    }
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        std::fprintf(stderr, "FAIL %s: exit status %d\n", name, WEXITSTATUS(status));
        std::fflush(stderr);
        return false;
    }
    std::printf("PASS %s\n", name);
    std::fflush(stdout);
    return true;
}

struct fixture {
    std::shared_ptr<msg::rdma::client::options> opts;
    std::shared_ptr<msg::rdma::device> dev;
    std::unique_ptr<msg::rdma::protection_domain> pd;
    std::shared_ptr<msg::rdma::client> master;
    std::shared_ptr<msg::rdma::memory_pool<::ibv_send_wr>> meta_pool;
    std::shared_ptr<msg::rdma::memory_pool<::ibv_send_wr>> data_pool;
    std::shared_ptr<std::list<std::weak_ptr<msg::rdma::client::connection>>> busy_list;
    std::shared_ptr<std::list<std::weak_ptr<msg::rdma::client::connection>>> busy_priority_list;

    explicit fixture(std::chrono::system_clock::duration rpc_timeout = std::chrono::seconds(30))
      : opts(make_opts(rpc_timeout))
      , dev(std::make_shared<msg::rdma::device>())
      , pd(std::make_unique<msg::rdma::protection_domain>(dev, std::string("mock0")))
      , master(std::make_shared<msg::rdma::client>("test", nullptr, opts, 0))
      , meta_pool(std::make_shared<msg::rdma::memory_pool<::ibv_send_wr>>(
          pd->value(), "m", 8, 4096, 0, 0, nullptr, msg::rdma::memory_backend::registered_heap))
      , data_pool(std::make_shared<msg::rdma::memory_pool<::ibv_send_wr>>(
          pd->value(), "d", 4, 4096, 0, 0, nullptr, msg::rdma::memory_backend::registered_heap))
      , busy_list(std::make_shared<std::list<std::weak_ptr<msg::rdma::client::connection>>>())
      , busy_priority_list(std::make_shared<std::list<std::weak_ptr<msg::rdma::client::connection>>>()) {}

    std::shared_ptr<msg::rdma::client::connection> make_conn(uint64_t serial) {
        return std::make_shared<msg::rdma::client::connection>(
          msg::rdma::connection_id{1, static_cast<msg::rdma::connection_id::serial_type>(serial)},
          serial,
          make_socket(*pd),
          opts,
          meta_pool,
          data_pool,
          busy_list,
          busy_priority_list,
          master,
          0,
          msg::rdma::memory_backend::registered_heap);
    }

    ~fixture() {
        if (meta_pool) meta_pool->close();
        if (data_pool) data_pool->close();
    }
};
} // namespace

namespace msg { namespace rdma { struct spdk_log_flag SPDK_LOG_msg = { .name = "msg", .enabled = false }; } }

extern "C" {
uint32_t spdk_env_get_current_core() { return 0; }
__be16 rdma_get_dst_port(struct rdma_cm_id*) { return htons(12345); }
__be16 rdma_get_src_port(struct rdma_cm_id*) { return htons(23456); }
uint32_t spdk_env_get_first_core() { return 0; }
uint32_t spdk_env_get_next_core(uint32_t) { return SPDK_ENV_LCORE_ID_ANY; }
uint32_t spdk_env_get_socket_id(uint32_t) { return 0; }
void* spdk_zmalloc(size_t size, size_t align, uint64_t*, int, uint32_t) {
    void* p = nullptr;
    if (posix_memalign(&p, align < sizeof(void*) ? sizeof(void*) : align, size) != 0) return nullptr;
    std::memset(p, 0, size);
    return p;
}
void* spdk_malloc(size_t size, size_t align, uint64_t*, int, uint32_t) {
    void* p = nullptr;
    if (posix_memalign(&p, align < sizeof(void*) ? sizeof(void*) : align, size) != 0) return nullptr;
    return p;
}
void spdk_free(void* p) { std::free(p); }
spdk_mempool* spdk_mempool_create(const char*, size_t count, size_t element_size, size_t, int) {
    auto* pool = new spdk_mempool;
    for (size_t i = 0; i < count; ++i) {
        auto* item = ::operator new(element_size);
        pool->objects.push_back(item);
        pool->available.push_back(item);
    }
    return pool;
}
void spdk_mempool_free(spdk_mempool* pool) {
    if (!pool) return;
    for (auto* item : pool->objects) ::operator delete(item);
    delete pool;
}
void* spdk_mempool_get(spdk_mempool* pool) {
    if (!pool || pool->available.empty()) return nullptr;
    auto* item = pool->available.back();
    pool->available.pop_back();
    return item;
}
void spdk_mempool_put(spdk_mempool* pool, void* item) {
    if (pool && item) pool->available.push_back(item);
}
size_t spdk_mempool_count(const spdk_mempool* pool) { return pool ? pool->available.size() : 0; }
void spdk_log(spdk_log_level, const char*, int, const char*, const char*, ...) {}
spdk_thread* spdk_get_thread() { return nullptr; }
int spdk_thread_send_msg(const spdk_thread*, spdk_msg_fn, void*) { return -1; }
spdk_poller* spdk_poller_register_named(spdk_poller_fn, void*, uint64_t, const char*) { return nullptr; }
void spdk_poller_unregister(spdk_poller**) {}

ibv_device** ibv_get_device_list(int* num_devices) {
    auto** list = static_cast<ibv_device**>(std::calloc(2, sizeof(ibv_device*)));
    list[0] = &mock_dev;
    list[1] = nullptr;
    if (num_devices) *num_devices = 1;
    return list;
}
void ibv_free_device_list(ibv_device** list) { std::free(list); }
const char* ibv_get_device_name(ibv_device* dev) { return dev ? dev->name : ""; }
__be64 ibv_get_device_guid(ibv_device*) { return 1; }
ibv_context* ibv_open_device(ibv_device*) { return &mock_verbs_ctx.context; }
int ibv_close_device(ibv_context*) { return 0; }
int ibv_query_device(ibv_context*, ibv_device_attr* attr) {
    std::memset(attr, 0, sizeof(*attr));
    attr->phys_port_cnt = 1;
    attr->max_qp_wr = 128;
    attr->max_sge = 16;
    return 0;
}
int (ibv_query_port)(ibv_context*, uint8_t, _compat_ibv_port_attr* attr) {
    return mock_query_port(nullptr, 1, reinterpret_cast<ibv_port_attr*>(attr));
}
int ibv_query_gid(ibv_context*, uint8_t, int, ibv_gid* gid) {
    std::memset(gid, 0, sizeof(*gid));
    gid->raw[10] = 0xff;
    gid->raw[11] = 0xff;
    gid->raw[12] = 127;
    gid->raw[15] = 1;
    return 0;
}
ibv_pd* ibv_alloc_pd(ibv_context*) { return &mock_pd; }
int ibv_dealloc_pd(ibv_pd*) { return 0; }
ibv_cq* ibv_create_cq(ibv_context*, int, void*, ibv_comp_channel*, int) { return &mock_cq; }
int ibv_destroy_cq(ibv_cq*) { return 0; }
ibv_mr* ibv_reg_mr(ibv_pd*, void* addr, size_t len, int) {
    auto* mr = new ibv_mr{};
    mr->addr = addr;
    mr->length = len;
    mr->lkey = static_cast<uint32_t>(++mock_reg_counter);
    mr->rkey = mr->lkey + 100;
    return mr;
}
ibv_mr* ibv_reg_mr_iova2(ibv_pd*, void*, size_t, uint64_t, unsigned int) { return nullptr; }
int ibv_dereg_mr(ibv_mr* mr) {
    delete mr;
    return 0;
}
int ibv_query_qp(ibv_qp*, ibv_qp_attr* attr, int, ibv_qp_init_attr*) {
    if (attr) attr->qp_state = IBV_QPS_RTS;
    return 0;
}
int ibv_modify_qp(ibv_qp*, ibv_qp_attr*, int) { return 0; }
int ibv_destroy_qp(ibv_qp*) { return 0; }
bool mlx5dv_is_supported(ibv_device*) { return false; }
ibv_qp* mlx5dv_create_qp(ibv_context*, ibv_qp_init_attr_ex*, mlx5dv_qp_init_attr*) { return nullptr; }

rdma_event_channel* rdma_create_event_channel() { return &mock_channel; }
void rdma_destroy_event_channel(rdma_event_channel*) {}
int rdma_get_cm_event(rdma_event_channel*, rdma_cm_event**) {
    errno = EAGAIN;
    return -1;
}
int rdma_ack_cm_event(rdma_cm_event*) { return 0; }
const char* rdma_event_str(rdma_cm_event_type) { return "MOCK_EVENT"; }
int rdma_create_qp(rdma_cm_id* id, ibv_pd*, ibv_qp_init_attr*) {
    id->qp = &mock_qp;
    return 0;
}
int rdma_establish(rdma_cm_id*) { return 0; }
int rdma_accept(rdma_cm_id*, rdma_conn_param*) { return 0; }
int rdma_connect(rdma_cm_id*, rdma_conn_param*) { return 0; }
int rdma_disconnect(rdma_cm_id*) { return 0; }
int rdma_destroy_id(rdma_cm_id* id) {
    delete id;
    return 0;
}
int rdma_getaddrinfo(const char*, const char*, const rdma_addrinfo*, rdma_addrinfo** res) {
    *res = &mock_ai;
    return 0;
}
void rdma_freeaddrinfo(rdma_addrinfo*) {}
int rdma_create_id(rdma_event_channel*, rdma_cm_id**, void*, rdma_port_space) { return -1; }
int rdma_bind_addr(rdma_cm_id*, sockaddr*) { return 0; }
int rdma_resolve_addr(rdma_cm_id*, sockaddr*, sockaddr*, int) { return 0; }
int rdma_resolve_route(rdma_cm_id*, int) { return 0; }
int rdma_set_option(rdma_cm_id*, int, int, void*, size_t) { return 0; }
int rdma_listen(rdma_cm_id*, int) { return 0; }
int rdma_init_qp_attr(rdma_cm_id*, ibv_qp_attr*, int*) { return 0; }
}

int main() {
    init_mock_rdma();
    const auto* method = get_test_method();
    bool ok = true;

    ok &= run_in_child("stale_normal_connection_on_shared_busy_list", [method] {
        fixture f;
        auto conn0 = f.make_conn(1);
        auto conn2 = f.make_conn(2);
        msg::rpc_controller ctrlr;
        google::protobuf::BytesValue req, resp;
        counting_closure done;
        conn0->enqueue_request(make_request(1, method, &ctrlr, &req, &resp, &done));
        require(f.busy_list->size() == 1);

        auto keep_alive = conn0;
        conn0->request_shutdown(msg::rdma::client::connection::state::bad_event);
        (void)conn0->handle_poll();
        require(conn0->is_terminated());
        require(done.calls == 1 && ctrlr.Failed() && ctrlr.ErrorText() == "bad ib/cm event");

        std::fprintf(stderr, "before conn2->handle_poll: busy=%zu done=%d failed=%d\n", f.busy_list->size(), done.calls, ctrlr.Failed());
        const int poll_rc = conn2->handle_poll();
        (void)poll_rc;
        require(f.busy_list->empty());
        require(done.calls == 1);
    });

    ok &= run_in_child("stale_priority_connection_on_shared_busy_priority_list", [method] {
        fixture f;
        auto conn0 = f.make_conn(1);
        auto conn2 = f.make_conn(2);
        msg::rpc_controller ctrlr0, ctrlr2;
        ctrlr0.set_priority();
        ctrlr2.set_priority();
        google::protobuf::BytesValue req, resp;
        counting_closure done0, done2;
        conn0->enqueue_request(make_request(1, method, &ctrlr0, &req, &resp, &done0));
        conn2->enqueue_request(make_request(2, method, &ctrlr2, &req, &resp, &done2));
        require(f.busy_priority_list->size() == 2);

        auto keep_alive = conn0;
        conn0->request_shutdown(msg::rdma::client::connection::state::bad_event);
        (void)conn0->handle_poll();
        require(done0.calls == 1 && ctrlr0.Failed());

        (void)conn2->handle_poll();
        require(f.busy_priority_list->size() == 1);
        require(f.busy_priority_list->front().lock() == conn2);

        (void)conn2->handle_poll();
        require(f.busy_priority_list->empty());
        require(done2.calls == 0);
        conn2->request_shutdown(msg::rdma::client::connection::state::shutdown);
        (void)conn2->handle_poll();
        require(done2.calls == 1 && ctrlr2.Failed());
    });

    ok &= run_in_child("reentrant_shutdown_in_normal_rpc_closure", [method] {
        fixture f(std::chrono::seconds(-1));
        auto conn0 = f.make_conn(1);
        msg::rpc_controller ctrlr1, ctrlr2;
        google::protobuf::BytesValue req, resp;
        counting_closure done1, done2;
        done1.hook = [&conn0] { conn0->shutdown_now(); };
        conn0->enqueue_request(make_request(1, method, &ctrlr1, &req, &resp, &done1));
        conn0->enqueue_request(make_request(2, method, &ctrlr2, &req, &resp, &done2));
        require(f.busy_list->size() == 1);

        (void)conn0->handle_poll();
        require(conn0->is_terminated());
        require(done1.calls == 1 && ctrlr1.Failed());
        require(done2.calls == 1 && ctrlr2.Failed());
        require(ctrlr2.ErrorText() == "connection terminated");
        require(f.busy_list->empty());
    });

    ok &= run_in_child("reentrant_shutdown_in_priority_rpc_closure", [method] {
        fixture f(std::chrono::seconds(-1));
        auto conn0 = f.make_conn(1);
        msg::rpc_controller ctrlr1, ctrlr2;
        ctrlr1.set_priority();
        ctrlr2.set_priority();
        google::protobuf::BytesValue req, resp;
        counting_closure done1, done2;
        done1.hook = [&conn0] { conn0->shutdown_now(); };
        conn0->enqueue_request(make_request(1, method, &ctrlr1, &req, &resp, &done1));
        conn0->enqueue_request(make_request(2, method, &ctrlr2, &req, &resp, &done2));
        require(f.busy_priority_list->size() == 1);

        (void)conn0->handle_poll();
        require(conn0->is_terminated());
        require(done1.calls == 1 && ctrlr1.Failed() && ctrlr1.ErrorText() == "timeout");
        require(done2.calls == 1 && ctrlr2.Failed() && ctrlr2.ErrorText() == "timeout");
        require(f.busy_priority_list->empty());
    });

    ok &= run_in_child("direct_process_calls_with_reset_busy_lists", [method] {
        fixture f;
        auto conn0 = f.make_conn(1);
        msg::rpc_controller ctrlr;
        google::protobuf::BytesValue req, resp;
        counting_closure done;
        conn0->enqueue_request(make_request(1, method, &ctrlr, &req, &resp, &done));
        auto it = f.busy_list->begin();
        conn0->shutdown_now();
        require(done.calls == 1 && ctrlr.Failed() && ctrlr.ErrorText() == "connection terminated");
        require(!conn0->process_rpc_request(it));
        require(!conn0->process_priority_rpc_request(it));
        f.busy_list->erase(it);
    });

    if (!ok) return 1;
    std::puts("RDMA client busy list lifecycle checks passed");
    return 0;
}
