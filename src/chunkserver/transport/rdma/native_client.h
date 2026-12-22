#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct omni_rdma_client omni_rdma_client;

enum omni_rdma_status {
    OMNI_RDMA_OK,
    OMNI_RDMA_NOT_SENT,
    OMNI_RDMA_UNKNOWN,
    OMNI_RDMA_INVALID,
    OMNI_RDMA_UNAVAILABLE,
    OMNI_RDMA_CONNECT_FAILED,
    OMNI_RDMA_INTERNAL,
    OMNI_RDMA_UNSUPPORTED
};

int omni_rdma_create(omni_rdma_client** client);
int omni_rdma_call(omni_rdma_client* client, const char* address, uint16_t port,
                  const char* service, const char* method, const void* input,
                  size_t input_size, uint32_t timeout_ms, void** output, size_t* output_size);
void omni_rdma_free(void* output);
void omni_rdma_stop(omni_rdma_client* client);
void omni_rdma_close(omni_rdma_client* client);

#ifdef __cplusplus
}
#endif
