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
    std::unique_ptr<msg::rpc_payload> payload{};
    bool slot_unavailable{};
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
            else if (!_task->controller.Failed() && _task->output->SerializeToString(&reply.bytes)) {
                reply.status = OMNI_RDMA_OK;
                reply.payload = _task->controller.take_response_bytes();
                reply.slot_unavailable = _task->controller.response_slot_unavailable();
            }
            _task->completion.set_value(std::move(reply));
        } catch (...) {
            _task->completion.set_exception(std::current_exception());
        }
    }

private:
    std::shared_ptr<request> _task;
};
}

struct omni_rdma_payload {
    std::shared_ptr<msg::rdma::native_payload_pool> pool;
    std::shared_ptr<const char> bytes;
    size_t size;
};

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
    std::shared_ptr<msg::rdma::native_payload_pool> payloads;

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

    void run(std::promise<int> ready, unsigned slots) noexcept {
        std::shared_ptr<msg::rdma::client> core;
        try {
            boost::property_tree::ptree settings;
            auto options = msg::rdma::client::make_options(settings);
            options->shutdown_timeout = std::chrono::seconds(2);
            core = std::make_shared<msg::rdma::client>("native", nullptr, std::move(options),
                SPDK_ENV_SOCKET_ID_ANY, nullptr, slots);
            core->start();
            payloads = core->native_payloads();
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
    return omni_rdma_create_with_slots(client, msg::rdma::native_payload_pool::slot_count);
}

extern "C" int omni_rdma_create_with_slots(omni_rdma_client** client, unsigned slots) {
    if (!client) return OMNI_RDMA_INVALID;
    *client = nullptr;
    if (slots < 2 || slots > msg::rdma::native_payload_pool::max_slot_count) return OMNI_RDMA_INVALID;
    try {
        auto instance = std::make_unique<omni_rdma_client>();
        std::promise<int> ready;
        auto status = ready.get_future();
        instance->worker = std::thread(&omni_rdma_client::run, instance.get(), std::move(ready), slots);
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

static int call_with_payload(omni_rdma_client* client, const char* address, uint16_t port,
                                          const char* service, const char* method, const void* input,
                                          size_t input_size, const omni_rdma_payload* payload,
                                          uint32_t timeout_ms, void** output, size_t* output_size,
                                          omni_rdma_payload** reply_payload, int* slot_unavailable) {
    if (!output || !output_size) return OMNI_RDMA_INVALID;
    *output = nullptr;
    *output_size = 0;
    if (reply_payload) *reply_payload = nullptr;
    if (slot_unavailable) *slot_unavailable = 0;
    if (!client || !address || !*address || !port || !service || !method ||
        (!input && input_size) || input_size > INT_MAX || !timeout_ms) return OMNI_RDMA_INVALID;
    try {
        const auto deadline = clock_type::now() + std::chrono::milliseconds(timeout_ms);
        const auto* descriptor = osd::rpc_service_osd::descriptor();
        const auto* operation = descriptor->full_name() == service ? descriptor->FindMethodByName(method) : nullptr;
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
        if (payload) {
            using chunk_request = osd::native_chunk_request;
            const auto* write = dynamic_cast<const chunk_request*>(task->input.get());
            if (!write || (write->operation() != chunk_request::PUT && write->operation() != chunk_request::PREPARE &&
                           write->operation() != chunk_request::OWNED_PUT &&
                           write->operation() != chunk_request::OWNED_PREPARE) ||
                payload->pool != client->payloads ||
                !task->controller.attach_request_bytes(*write, chunk_request::kDataFieldNumber, payload->bytes, payload->size))
                return OMNI_RDMA_INVALID;
        }
        if (reply_payload) {
            const auto* read = dynamic_cast<const osd::native_chunk_request*>(task->input.get());
            if (!read || read->operation() != osd::native_chunk_request::READ) return OMNI_RDMA_INVALID;
            task->controller.accept_external_response(slot_unavailable != nullptr);
        }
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
        if (response.wait_until(deadline) != std::future_status::ready) return OMNI_RDMA_DEADLINE_EXCEEDED;
        auto reply = response.get();
        if (reply.status != OMNI_RDMA_OK) return reply.status;
        std::unique_ptr<omni_rdma_payload> received;
        if (reply.payload) {
            if (!reply_payload || reply.payload->field_number != osd::native_chunk_reply::kDataFieldNumber)
                return OMNI_RDMA_UNKNOWN;
            received = std::make_unique<omni_rdma_payload>(omni_rdma_payload{
                {}, std::move(reply.payload->data), reply.payload->size});
        }
        if (!reply.bytes.empty()) {
            *output = std::malloc(reply.bytes.size());
            if (!*output) return OMNI_RDMA_UNKNOWN;
            std::memcpy(*output, reply.bytes.data(), reply.bytes.size());
            *output_size = reply.bytes.size();
        }
        if (reply_payload) *reply_payload = received.release();
        if (slot_unavailable) *slot_unavailable = reply.slot_unavailable;
        return OMNI_RDMA_OK;
    } catch (...) {
        return OMNI_RDMA_UNKNOWN;
    }
}

extern "C" int omni_rdma_call_with_payload(omni_rdma_client* client, const char* address, uint16_t port,
                                          const char* service, const char* method, const void* input,
                                          size_t input_size, const omni_rdma_payload* payload,
                                          uint32_t timeout_ms, void** output, size_t* output_size,
                                          omni_rdma_payload** reply_payload) {
    return call_with_payload(client, address, port, service, method, input, input_size, payload,
                             timeout_ms, output, output_size, reply_payload, nullptr);
}

extern "C" int omni_rdma_call_with_shared_reply(omni_rdma_client* client, const char* address, uint16_t port,
                                               const char* service, const char* method, const void* input,
                                               size_t input_size, uint32_t timeout_ms, void** output,
                                               size_t* output_size, omni_rdma_payload** reply_payload, int* slot_unavailable) {
    return call_with_payload(client, address, port, service, method, input, input_size, nullptr,
                             timeout_ms, output, output_size, reply_payload, slot_unavailable);
}

extern "C" int omni_rdma_call(omni_rdma_client* client, const char* address, uint16_t port,
                             const char* service, const char* method, const void* input,
                             size_t input_size, uint32_t timeout_ms, void** output, size_t* output_size) {
    return omni_rdma_call_with_payload(client, address, port, service, method, input, input_size,
                                     nullptr, timeout_ms, output, output_size, nullptr);
}

static int alloc_payload(omni_rdma_client* client, size_t size, omni_rdma_payload** payload, bool shared_only) {
    if (!payload) return OMNI_RDMA_INVALID;
    *payload = nullptr;
    if (!client || !size || size > msg::rdma::native_payload_pool::slot_size) return OMNI_RDMA_INVALID;
    try {
        auto pool = client->payloads;
        if (!pool) return OMNI_RDMA_UNAVAILABLE;
        auto slot = pool->acquire(size, true, shared_only);
        if (!slot) return OMNI_RDMA_NOT_SENT;
        *payload = new omni_rdma_payload{std::move(pool), std::move(slot), size};
        return OMNI_RDMA_OK;
    } catch (...) {
        return OMNI_RDMA_NOT_SENT;
    }
}

extern "C" int omni_rdma_alloc_payload(omni_rdma_client* client, size_t size, omni_rdma_payload** payload) {
    return alloc_payload(client, size, payload, false);
}

extern "C" int omni_rdma_alloc_shared_payload(omni_rdma_client* client, size_t size, omni_rdma_payload** payload) {
    return alloc_payload(client, size, payload, true);
}

extern "C" int omni_rdma_get_pool_usage(const omni_rdma_client* client, omni_rdma_pool_usage* usage) {
    if (!client || !usage) return OMNI_RDMA_INVALID;
    if (!client->payloads) return OMNI_RDMA_UNAVAILABLE;
    auto snapshot = client->payloads->stats();
    *usage = {snapshot.capacity, snapshot.free, snapshot.peak, snapshot.reads, snapshot.writes,
              snapshot.read_failures, snapshot.write_failures};
    return OMNI_RDMA_OK;
}

extern "C" int omni_rdma_copy_payload(omni_rdma_client* client, const void* data, size_t size,
                                     omni_rdma_payload** payload) {
    if (!data) return OMNI_RDMA_INVALID;
    auto status = omni_rdma_alloc_payload(client, size, payload);
    if (status == OMNI_RDMA_OK) std::memcpy(omni_rdma_writable_payload(*payload), data, size);
    return status;
}

extern "C" void* omni_rdma_writable_payload(omni_rdma_payload* payload) {
    return payload ? const_cast<char*>(payload->bytes.get()) : nullptr;
}

extern "C" int omni_rdma_shrink_payload(omni_rdma_payload* payload, size_t size) {
    if (!payload || !size || size > payload->size) return OMNI_RDMA_INVALID;
    payload->size = size;
    return OMNI_RDMA_OK;
}

extern "C" const void* omni_rdma_payload_data(const omni_rdma_payload* payload, size_t* size) {
    if (!payload || !size) return nullptr;
    *size = payload->size;
    return payload->bytes.get();
}

extern "C" void omni_rdma_release_payload(omni_rdma_payload* payload) { delete payload; }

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
