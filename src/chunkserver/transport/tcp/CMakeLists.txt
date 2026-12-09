find_package(Threads REQUIRED)

# glibc provides asynchronous DNS through libanl on older distributions.
compile_library(
  NAME tcp
  DEPS protobuf Threads::Threads anl
)
