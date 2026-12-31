#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct omni_rdma_client omni_rdma_client;
typedef struct omni_rdma_payload omni_rdma_payload;

typedef struct omni_rdma_pool_usage {
    unsigned capacity, free_slots, peak, reads, writes;
    uint64_t read_failures, write_failures;
} omni_rdma_pool_usage;

enum omni_rdma_status {
    OMNI_RDMA_OK,
    OMNI_RDMA_NOT_SENT,
    OMNI_RDMA_UNKNOWN,
    OMNI_RDMA_INVALID,
    OMNI_RDMA_UNAVAILABLE,
    OMNI_RDMA_CONNECT_FAILED,
    OMNI_RDMA_INTERNAL,
    OMNI_RDMA_UNSUPPORTED,
    OMNI_RDMA_DEADLINE_EXCEEDED
};

int omni_rdma_create(omni_rdma_client** client);
int omni_rdma_create_with_slots(omni_rdma_client** client, unsigned slots);
int omni_rdma_get_pool_usage(const omni_rdma_client* client, omni_rdma_pool_usage* usage);
int omni_rdma_call(omni_rdma_client* client, const char* address, uint16_t port,
                  const char* service, const char* method, const void* input,
                  size_t input_size, uint32_t timeout_ms, void** output, size_t* output_size);
int omni_rdma_copy_payload(omni_rdma_client* client, const void* data, size_t size, omni_rdma_payload** payload);
int omni_rdma_alloc_payload(omni_rdma_client* client, size_t size, omni_rdma_payload** payload);
int omni_rdma_alloc_shared_payload(omni_rdma_client* client, size_t size, omni_rdma_payload** payload);
void* omni_rdma_writable_payload(omni_rdma_payload* payload);
int omni_rdma_shrink_payload(omni_rdma_payload* payload, size_t size);
void omni_rdma_release_payload(omni_rdma_payload* payload);
int omni_rdma_call_with_payload(omni_rdma_client* client, const char* address, uint16_t port,
                               const char* service, const char* method, const void* input, size_t input_size,
                               const omni_rdma_payload* payload, uint32_t timeout_ms, void** output, size_t* output_size,
                               omni_rdma_payload** reply_payload);
int omni_rdma_call_with_shared_reply(omni_rdma_client* client, const char* address, uint16_t port,
                                    const char* service, const char* method, const void* input, size_t input_size,
                                    uint32_t timeout_ms, void** output, size_t* output_size,
                                    omni_rdma_payload** reply_payload, int* slot_unavailable);
const void* omni_rdma_payload_data(const omni_rdma_payload* payload, size_t* size);
void omni_rdma_free(void* output);
void omni_rdma_stop(omni_rdma_client* client);
void omni_rdma_close(omni_rdma_client* client);

#ifdef __cplusplus
}
#endif
