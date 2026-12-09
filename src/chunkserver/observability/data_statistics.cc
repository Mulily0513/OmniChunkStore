#include "data_statistics.h"

std::shared_ptr<data_statistics> g_data_statistics{nullptr};

static int io_statistics_poller(void *arg) {
    data_statistics *ds = (data_statistics *)arg;
    ds->send_data_to_mon();
    return 0;
}

void data_statistics::send_data_to_mon() {
    if(!_report)
        return;
    if(_ios.size() == 0)
        return;
    auto ios = std::exchange(_ios, {});
    _report(ios);
}

data_statistics::data_statistics()
: _thread(spdk_get_thread()){
    _io_statistics_poller = spdk_poller_register_named(io_statistics_poller, this, 1 * 500 * 1000, "io_statistics_poller");
}

struct thread_context {
    data_statistics *ds;
    observability::io_operation type;
    std::string pg_name;
    uint64_t bytes;
};

static void thread_done(void *arg){
    thread_context *ctx = (thread_context *)arg;
    ctx->ds->insert_data(ctx->type, ctx->pg_name, ctx->bytes);
    delete ctx;
}

void data_statistics::add_data(observability::io_operation type,  std::string &pg_name, uint64_t bytes){
    if(spdk_get_thread() != _thread){
        thread_context *ctx = new thread_context{.ds = this, .type = type, .pg_name = pg_name, .bytes = bytes};
        spdk_thread_send_msg(_thread, thread_done, ctx);
    } else {
        insert_data(type, pg_name, bytes);
    }
}
