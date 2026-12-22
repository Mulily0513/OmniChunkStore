#include "transport/rdma/native_client.h"

#include "transport/rdma/client.h"
#include "transport/generated/chunkserver.pb.h"
#include "transport/generated/internal_osd.pb.h"

#include <string_view>
#include <condition_variable>
#include <deque>
#include <future>
#include <map>
#include <mutex>
#include <thread>

namespace {
using clock_type = std::chrono::steady_clock;
using channel = msg::rdma::client::connection;
using endpoint_key = std::pair<std::string, uint16_t>;

struct result {
    int status;
    std::string bytes;
};

struct request {
    endpoint_key peer;
    const google::protobuf::MethodDescriptor* method{};
    std::unique_ptr<google::protobuf::Message> input;
    std::unique_ptr<google::protobuf::Message> output;
    msg::rpc_controller controller;
    clock_type::time_point deadline;
    std::promise<result> completion;
};

class call_completion final : public google::protobuf::Closure {
public:
    explicit call_completion(std::shared_ptr<request> task) : _task(std::move(task)) {}

    void Run() override {
        std::unique_ptr<call_completion> owner(this);
        try {
            result reply{OMNI_RDMA_UNKNOWN, {}};
            if (_task->controller.failure() == msg::rpc_controller::failure_kind::not_sent)
                reply.status = OMNI_RDMA_NOT_SENT;
            else if (_task->controller.failure() == msg::rpc_controller::failure_kind::unsupported)
                reply.status = OMNI_RDMA_UNSUPPORTED;
            else if (_task->controller.failure() == msg::rpc_controller::failure_kind::rejected)
                reply.status = OMNI_RDMA_INVALID;
            else if (!_task->controller.Failed() && _task->output->SerializeToString(&reply.bytes))
                reply.status = OMNI_RDMA_OK;
            _task->completion.set_value(std::move(reply));
        } catch (...) {
            _task->completion.set_exception(std::current_exception());
        }
    }

private:
    std::shared_ptr<request> _task;
};
}

struct omni_rdma_client {
    std::mutex lock;
    std::condition_variable wake;
    bool closing{};
    bool draining{};
    std::deque<std::shared_ptr<request>> queue;
    std::map<endpoint_key, std::weak_ptr<channel>> connections;
    std::map<endpoint_key, std::vector<std::shared_ptr<request>>> connecting;
    std::vector<std::weak_ptr<request>> outstanding;
    std::thread worker;

    void send(std::shared_ptr<request> task, const std::shared_ptr<channel>& connection) {
        if (!connection || clock_type::now() >= task->deadline) {
            task->completion.set_value({OMNI_RDMA_NOT_SENT, {}});
            return;
        }
        auto* completion = new call_completion(task);
        connection->CallMethod(task->method, &task->controller, task->input.get(), task->output.get(), completion);
    }

    void dispatch(const std::shared_ptr<msg::rdma::client>& core, std::shared_ptr<request> task) {
        if (clock_type::now() >= task->deadline) {
            send(std::move(task), {});
            return;
        }
        std::erase_if(connections, [](const auto& entry) { return entry.second.expired(); });
        const auto cached = connections.find(task->peer);
        if (cached != connections.end()) {
            if (auto connection = cached->second.lock(); connection && !connection->is_terminated()) {
                send(std::move(task), connection);
                return;
            }
            connections.erase(cached);
        }
        const auto peer = task->peer;
        auto pending = connecting.find(peer);
        if (pending != connecting.end()) {
            pending->second.push_back(std::move(task));
            return;
        }
        if (connections.size() + connecting.size() >= 128) {
            send(std::move(task), {});
            return;
        }
        connecting[peer].push_back(std::move(task));
        core->emplace_connection(peer.first, peer.second,
          [this, peer](bool connected, std::shared_ptr<channel> connection) {
              auto waiting = connecting.extract(peer);
              if (waiting.empty()) return;
              if (connected && connection && !draining) connections[peer] = connection;
              for (auto& pending_task : waiting.mapped()) {
                  if (draining) send(std::move(pending_task), {});
                  else if (connected && connection) send(std::move(pending_task), connection);
                  else pending_task->completion.set_value({OMNI_RDMA_CONNECT_FAILED, {}});
              }
          });
    }

    void run(std::promise<int> ready) noexcept {
        std::shared_ptr<msg::rdma::client> core;
        try {
            boost::property_tree::ptree settings;
            auto options = msg::rdma::client::make_options(settings);
            options->shutdown_timeout = std::chrono::seconds(2);
            core = std::make_shared<msg::rdma::client>("native", nullptr, std::move(options));
            core->start();
            ready.set_value(OMNI_RDMA_OK);
        } catch (const msg::rdma::unavailable&) {
            ready.set_value(OMNI_RDMA_UNAVAILABLE);
            return;
        } catch (...) {
            ready.set_value(OMNI_RDMA_INTERNAL);
            return;
        }
        for (;;) {
            std::deque<std::shared_ptr<request>> batch;
            {
                std::unique_lock guard(lock);
                if (queue.empty() && !closing)
                    wake.wait_for(guard, std::chrono::microseconds(100));
                if (closing) break;
                batch.swap(queue);
            }
            for (auto& task : batch) dispatch(core, std::move(task));
            core->poll_manual();
        }
        draining = true;
        for (auto& task : queue) send(std::move(task), {});
        queue.clear();
        core->stop();
        while (!core->stopped()) {
            core->poll_manual();
            if (!core->stopped()) std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
        for (auto& entry : connecting) {
            for (auto& task : entry.second) send(std::move(task), {});
        }
        connecting.clear();
    }
};

extern "C" int omni_rdma_create(omni_rdma_client** client) {
    if (!client) return OMNI_RDMA_INVALID;
    *client = nullptr;
    try {
        auto instance = std::make_unique<omni_rdma_client>();
        std::promise<int> ready;
        auto status = ready.get_future();
        instance->worker = std::thread(&omni_rdma_client::run, instance.get(), std::move(ready));
        const auto code = status.get();
        if (code != OMNI_RDMA_OK) {
            instance->worker.join();
            return code;
        }
        *client = instance.release();
        return OMNI_RDMA_OK;
    } catch (...) {
        return OMNI_RDMA_INTERNAL;
    }
}

extern "C" int omni_rdma_call(omni_rdma_client* client, const char* address, uint16_t port,
                             const char* service, const char* method, const void* input,
                             size_t input_size, uint32_t timeout_ms, void** output, size_t* output_size) {
    if (!output || !output_size) return OMNI_RDMA_INVALID;
    *output = nullptr;
    *output_size = 0;
    if (!client || !address || !*address || !port || !service || !method ||
        (!input && input_size) || input_size > INT_MAX || !timeout_ms) return OMNI_RDMA_INVALID;
    try {
        const auto deadline = clock_type::now() + std::chrono::milliseconds(timeout_ms);
        const auto* descriptor = osd::rpc_service_osd::descriptor();
        const auto* operation = descriptor->full_name() == service ? descriptor->FindMethodByName(method) : nullptr;
        if (!operation && std::string_view(method) == "process_immutable_replica") {
            const auto* replica_service = osd::internal_rpc_service_osd::descriptor();
            if (replica_service->full_name() == service)
                operation = replica_service->FindMethodByName(method);
        }
        if (!operation) return OMNI_RDMA_UNSUPPORTED;
        auto* factory = google::protobuf::MessageFactory::generated_factory();
        const auto* input_type = factory->GetPrototype(operation->input_type());
        const auto* output_type = factory->GetPrototype(operation->output_type());
        if (!input_type || !output_type) return OMNI_RDMA_INVALID;
        auto task = std::make_shared<request>();
        task->peer = {address, port};
        task->method = operation;
        task->input.reset(input_type->New());
        task->output.reset(output_type->New());
        if (!task->input->ParseFromArray(input, static_cast<int>(input_size))) return OMNI_RDMA_INVALID;
        task->deadline = deadline;
        auto response = task->completion.get_future();
        {
            std::lock_guard guard(client->lock);
            std::erase_if(client->outstanding, [](const auto& pending) { return pending.expired(); });
            if (client->closing || client->outstanding.size() >= 128) return OMNI_RDMA_NOT_SENT;
            client->outstanding.emplace_back(task);
            client->queue.push_back(task);
            client->wake.notify_one();
        }
        task.reset();
        if (response.wait_until(deadline) != std::future_status::ready) return OMNI_RDMA_UNKNOWN;
        auto reply = response.get();
        if (reply.status != OMNI_RDMA_OK || reply.bytes.empty()) return reply.status;
        *output = std::malloc(reply.bytes.size());
        if (!*output) return OMNI_RDMA_UNKNOWN;
        std::memcpy(*output, reply.bytes.data(), reply.bytes.size());
        *output_size = reply.bytes.size();
        return OMNI_RDMA_OK;
    } catch (...) {
        return OMNI_RDMA_UNKNOWN;
    }
}

extern "C" void omni_rdma_free(void* output) { std::free(output); }

extern "C" void omni_rdma_stop(omni_rdma_client* client) {
    if (!client) return;
    std::lock_guard guard(client->lock);
    client->closing = true;
    client->wake.notify_one();
}

extern "C" void omni_rdma_close(omni_rdma_client* client) {
    if (!client) return;
    omni_rdma_stop(client);
    client->worker.join();
    delete client;
}
