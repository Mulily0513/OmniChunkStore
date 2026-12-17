#include "service/dataplane/dataplane.h"
#include "pg/manager.h"

void dataplane::append_entries(google::protobuf::RpcController*, const msg_appendentries_t* request,
              msg_appendentries_response_t* response, google::protobuf::Closure* done) {
        _pm->process(request, response, done);
    }

void dataplane::vote(google::protobuf::RpcController*, const msg_requestvote_t* request,
              msg_requestvote_response_t* response, google::protobuf::Closure* done) {
        _pm->process(request, response, done);
    }

void dataplane::snapshot_check(google::protobuf::RpcController*, const snapshot_check_request* request,
              snapshot_check_response* response, google::protobuf::Closure* done) {
        _pm->process(request, response, done);
    }

void dataplane::install_snapshot(google::protobuf::RpcController*, const installsnapshot_request* request,
              installsnapshot_response* response, google::protobuf::Closure* done) {
        _pm->process(request, response, done);
    }

void dataplane::timeout_now(google::protobuf::RpcController*, const timeout_now_request* request,
              timeout_now_response* response, google::protobuf::Closure* done) {
        _pm->process(request, response, done);
    }

void dataplane::heartbeat(google::protobuf::RpcController*, const heartbeat_request* request,
              heartbeat_response* response, google::protobuf::Closure* done) {
        _pm->process(request, response, done);
    }
