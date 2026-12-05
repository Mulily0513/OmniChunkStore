find_package(Threads REQUIRED)

# Socket workers and the wire protocol compile independently of SPDK and RDMA.
# The embedding service supplies the observability hooks and any executor.
compile_library(
  NAME tcp
  DEPS protobuf Threads::Threads
)
