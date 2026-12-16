find_package(Threads REQUIRED)

# glibc provides asynchronous DNS through libanl on older distributions.
compile_library(
  NAME tcp
  DEPS omnistore_runtime_observability protobuf Threads::Threads anl
)
