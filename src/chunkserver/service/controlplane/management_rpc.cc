#include "service/controlplane/controlplane.h"

#include <grpc/support/time.h>
#include <grpcpp/server_builder.h>
#include <thread>
#include <type_traits>

struct controlplane::management_call {
    virtual ~management_call() = default;
    virtual void proceed(bool) = 0;
};

template<class Request, class Reply, auto handler>
struct controlplane::management_unary final : management_call {
    using binding = void (msg::OSDControlService::AsyncService::*)(grpc::ServerContext*, Request*,
        grpc::ServerAsyncResponseWriter<Reply>*, grpc::CompletionQueue*, grpc::ServerCompletionQueue*, void*);
    management_unary(controlplane& owner, binding accept)
      : owner(owner), accept(accept), writer(&context) {
        (owner.*accept)(&context, &request, &writer, owner._management_queue.get(),
                        owner._management_queue.get(), this);
    }

    void proceed(bool ok) override {
        if (!ok || finishing) {
            delete this;
            return;
        }
        finishing = true;
        if (owner._management_stopping)
            return finish({grpc::StatusCode::UNAVAILABLE, "OSD management is stopping"});
        new management_unary(owner, accept);
        if constexpr (std::is_invocable_r_v<grpc::Status, decltype(handler), controlplane&, const Request&, Reply&>) {
            finish((owner.*handler)(request, reply));
        } else {
            (owner.*handler)(request, reply, [this](grpc::Status status) { finish(std::move(status)); });
        }
    }

    void finish(grpc::Status status) { writer.Finish(reply, status, this); }

    controlplane& owner;
    binding accept;
    grpc::ServerContext context;
    Request request;
    Reply reply;
    grpc::ServerAsyncResponseWriter<Reply> writer;
    bool finishing{};
};

void controlplane::arm_management_calls() {
    using service = msg::OSDControlService::AsyncService;
    new management_unary<msg::OSDInfoRequest, msg::OSDInfoReply, &controlplane::get_management_info>(
        *this, &service::RequestGetInfo);
    new management_unary<msg::OSDStatusRequest, msg::OSDStatusReply, &controlplane::get_management_status>(
        *this, &service::RequestGetStatus);
    new management_unary<msg::InitializeOSDRequest, msg::OSDControlAck, &controlplane::initialize_management>(
        *this, &service::RequestInitialize);
    new management_unary<msg::OSDDesiredState, msg::OSDControlAck, &controlplane::apply_management>(
        *this, &service::RequestApplyDesiredState);
}

bool controlplane::launch_management_work(std::function<void()> work) {
    try {
        std::thread(std::move(work)).detach();
        return true;
    } catch (const std::system_error& error) {
        SPDK_ERRLOG("cannot launch management work: %s\n", error.what());
        return false;
    }
}

void controlplane::start_management(std::string address, msg::OSDInfoReply inventory,
                                    std::string fence_path, apply_config_callback apply,
                                    std::function<void(int)> start, std::function<void(bool)> listening) {
    _inventory = std::move(inventory);
    _management_fence_path = std::move(fence_path);
    _apply_config = std::move(apply);
    _start_assigned_osd = std::move(start);
    _management_listening = std::move(listening);
    _owner_poller.register_poller([](void* arg) {
        return static_cast<controlplane*>(arg)->poll();
    }, this, 1000, "controlplane_owner_poller");
    for (uint32_t shard = 0; shard < _inventory.shard_count(); ++shard)
        _management_shards.push_back(std::make_shared<shard_observation>());
    _management_opening = true;
    if (!launch_management_work([self = shared_from_this(), address = std::move(address)] {
        grpc::ServerBuilder builder;
        builder.AddListeningPort(address, grpc::InsecureServerCredentials());
        builder.RegisterService(static_cast<msg::OSDControlService::AsyncService*>(self.get()));
        self->_management_queue = builder.AddCompletionQueue();
        self->_management_server = builder.BuildAndStart();
        const bool ok = static_cast<bool>(self->_management_server);
        if (!ok) {
            self->_management_queue->Shutdown();
            void* tag{};
            bool event_ok{};
            while (self->_management_queue->Next(&tag, &event_ok)) delete static_cast<management_call*>(tag);
            self->_management_queue.reset();
        }
        self->deliver([self, ok] { self->finish_management_start(ok); });
    })) finish_management_start(false);
}

void controlplane::finish_management_start(bool ok) {
    _management_opening = false;
    if (ok && !_management_stopping) {
        arm_management_calls();
        _management_poller.register_poller([](void* arg) {
            return static_cast<controlplane*>(arg)->poll_management();
        }, this, 1000, "monitor_management_rpc_poller");
    }
    std::exchange(_management_listening, {})(ok);
}

int controlplane::poll_management() {
    if (!_management_stopping) probe_management_shards();
    const auto no_wait = gpr_inf_past(GPR_CLOCK_MONOTONIC);
    int count = 0;
    for (; count < 32; ++count) {
        void* tag{};
        bool ok{};
        if (_management_queue->AsyncNext(&tag, &ok, no_wait) != grpc::CompletionQueue::GOT_EVENT)
            break;
        static_cast<management_call*>(tag)->proceed(ok);
    }
    return count ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;
}

void controlplane::stop_management() {
    _management_stopping = true;
    quiesce();
}

void controlplane::shutdown_management_if_drained() {
    if (!_management_stopping || _management_opening || _management_fence_pending ||
        _management_closing || !_management_server) return;
    if (!launch_management_work([self = shared_from_this()] {
        self->_management_server->Shutdown(std::chrono::system_clock::now());
        self->_management_queue->Shutdown();
        void* tag{};
        bool ok{};
        while (self->_management_queue->Next(&tag, &ok)) delete static_cast<management_call*>(tag);
        self->_management_server.reset();
        self->_management_queue.reset();
        self->deliver([self] {
            self->_management_closing = false;
            self->_management_shards.clear();
        });
    })) return;
    _management_closing = true;
    _management_poller.unregister_poller();
}
