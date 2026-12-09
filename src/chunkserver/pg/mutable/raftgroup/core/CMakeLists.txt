cmake_minimum_required(VERSION 3.16)

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  project(omnistore_raft_core LANGUAGES CXX)
  include(CTest)
endif()

add_library(omnistore_raft_core STATIC raft_core.cc)
target_compile_features(omnistore_raft_core PUBLIC cxx_std_17)

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR AND BUILD_TESTING)
  add_executable(test_raft_core test_raft_core.cc)
  target_link_libraries(test_raft_core PRIVATE omnistore_raft_core)
  add_test(NAME raft_core COMMAND test_raft_core)
endif()
