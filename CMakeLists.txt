# Copyright (c) 2023-2024 ChinaUnicom
# omnistore is licensed under Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
#          http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
# EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
# MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
# See the Mulan PSL v2 for more details.

cmake_minimum_required(VERSION 3.20)
project(OmniChunkStore VERSION 0.1 LANGUAGES CXX)
set(CMAKE_VERBOSE_MAKEFILE ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS 1)
list(APPEND CMAKE_MODULE_PATH ${CMAKE_CURRENT_SOURCE_DIR}/cmake)

option(OMNISTORE_DEPS_SKIP_BUILD "Use previously installed dependencies" ON)
option(OMNISTORE_DEPS_ONLY "Build managed dependencies only" OFF)
option(OMNISTORE_BUILD_GO "Include Monitor and omnistorectl in the CMake build" ON)

# CCACHE_DIR is initially provided by vtools
set(CCACHE_DIR $ENV{CCACHE_DIR} CACHE PATH "ccache directory")
set(ENV{CCACHE_DIR} ${CCACHE_DIR})
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_UNITY_BUILD_BATCH_SIZE 10)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

option(OMNISTORE_ENABLE_OCF "Build SPDK's optional write-through block cache" OFF)
if(OMNISTORE_ENABLE_OCF)
  add_compile_definitions(OMNISTORE_ENABLE_OCF)
endif()

if (DEPS_INSTALL_DIR)
  set(OMNISTORE_DEPS_INSTALL_DIR ${DEPS_INSTALL_DIR} CACHE STRING "Managed dependencies install directory")
else ()
  set(OMNISTORE_DEPS_INSTALL_DIR ${CMAKE_CURRENT_BINARY_DIR}/deps_install CACHE STRING "Managed dependencies install directory")
endif()

if (OMNISTORE_COLLECT_DURATION)
    add_compile_definitions(OMNISTORE_COLLECT_DURATION)
endif()

message("deps will install to ${OMNISTORE_DEPS_INSTALL_DIR}")

# ExternalProject keeps the dependency build tree in the host-mounted build
# directory, while the install prefix is normally a Docker volume.  If that
# volume is recreated, the ExternalProject completion stamp can outlive the
# installed files.  Keep SPDK's build-tree pkg-config directory as a fallback
# so a subsequent configure can still discover the already-built dependency
# and relink it into the fresh volume.
set(OMNISTORE_DEPS_BUILD_DIR ${CMAKE_CURRENT_BINARY_DIR}/deps_build)
set(OMNISTORE_SPDK_BUILD_DIR ${OMNISTORE_DEPS_BUILD_DIR}/spdk-prefix/src/spdk/build)

list(APPEND BASE_LD_FLAGS_LIST
  -L${OMNISTORE_DEPS_INSTALL_DIR}/lib
  -L${OMNISTORE_DEPS_INSTALL_DIR}/lib64
  )
set(PKG_CONFIG_PATH_LIST
  ${OMNISTORE_DEPS_INSTALL_DIR}/lib64/pkgconfig
  ${OMNISTORE_DEPS_INSTALL_DIR}/share/pkgconfig
  ${OMNISTORE_DEPS_INSTALL_DIR}/lib/pkgconfig
  ${OMNISTORE_SPDK_BUILD_DIR}/lib/pkgconfig
  )

list(APPEND BASE_CXX_FLAGS_LIST -fPIC)
list(APPEND BASE_C_FLAGS_LIST -fPIC)

if ("${CMAKE_BUILD_TYPE}" MATCHES "Debug")
  set(COMMON_LINKOPTS "-lasan -lubsan")
  add_compile_definitions(DEBUG)

  list(APPEND BASE_CXX_FLAGS_LIST
    -fsanitize=undefined
    -fsanitize=address)
  list(APPEND BASE_C_FLAGS_LIST
    -fsanitize=undefined
    -fsanitize=address)
  list(APPEND BASE_LD_FLAGS_LIST
    -fsanitize=undefined
    -fsanitize=address)
else()
  set(COMMON_LINKOPTS)
endif()


# join flag lists
string(JOIN " " BASE_C_FLAGS ${BASE_C_FLAGS_LIST})
string(JOIN " " BASE_CXX_FLAGS ${BASE_CXX_FLAGS_LIST})
string(JOIN " " BASE_LD_FLAGS ${BASE_LD_FLAGS_LIST})
string(JOIN ":" PKG_CONFIG_PATH ${PKG_CONFIG_PATH_LIST})


set(ENV{PKG_CONFIG_PATH}  "${PKG_CONFIG_PATH}")
set(CMAKE_CXX_FLAGS  "${CMAKE_CXX_FLAGS} ${BASE_CXX_FLAGS}")
if ("${CMAKE_CXX_COMPILER_ID}" STREQUAL "GNU")
  set(CMAKE_CXX_FLAGS  "${CMAKE_CXX_FLAGS} -fcoroutines")
endif()
set(CMAKE_C_FLAGS  "${CMAKE_C_FLAGS} ${BASE_C_FLAGS}")

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE "RelWithDebInfo" CACHE STRING
      "Choose: Debug, Release, RelWithDebInfo, MinSizeRel." FORCE)
endif()


set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} ${BASE_LD_FLAGS} -pie")
set(CMAKE_SHARED_LINKER_FLAGS "${BASE_LD_FLAGS}")
set(CMAKE_MODULE_LINKER_FLAGS "${BASE_LD_FLAGS}")

# don't export() the contents to registry
set(CMAKE_EXPORT_NO_PACKAGE_REGISTRY ON CACHE INTERNAL "" FORCE)

# disable system level registry /usr/local/share/cmake/*
set(CMAKE_FIND_PACKAGE_NO_SYSTEM_PACKAGE_REGISTRY ON CACHE INTERNAL "" FORCE)

# disable user package registry ~/.cmake/*
set(CMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY ON CACHE INTERNAL "" FORCE)
# build type specific flags
string(TOUPPER ${CMAKE_BUILD_TYPE} BUILD_TYPE)
set(CMAKE_C_FLAGS_BUILD_TYPE ${CMAKE_C_FLAGS_${BUILD_TYPE}})
set(CMAKE_CXX_FLAGS_BUILD_TYPE ${CMAKE_CXX_FLAGS_${BUILD_TYPE}})
if(NOT OMNISTORE_DEPS_SKIP_BUILD)
  configure_file(cmake/ExternalLibrary.cmake.in ${OMNISTORE_DEPS_BUILD_DIR}/CMakeLists.txt @ONLY)
  execute_process(COMMAND ${CMAKE_COMMAND} -G "${CMAKE_GENERATOR}" .
    RESULT_VARIABLE result
    WORKING_DIRECTORY ${OMNISTORE_DEPS_BUILD_DIR})
  if(result)
    message(FATAL_ERROR "CMake step for deps failed: ${result}")
  endif()
  execute_process(COMMAND ${CMAKE_COMMAND} --build .
    RESULT_VARIABLE result
    WORKING_DIRECTORY ${OMNISTORE_DEPS_BUILD_DIR})
  if(result)
    message(FATAL_ERROR "Build step for build failed: ${result}")
  endif()
endif()

if(OMNISTORE_DEPS_ONLY)
  return()
endif()

include(ProtocolGeneration)
if(OMNISTORE_BUILD_GO)
  include(Go)
endif()

find_package(PkgConfig REQUIRED)
pkg_check_modules(PROTOBUF REQUIRED IMPORTED_TARGET protobuf)
pkg_check_modules(GRPCPP REQUIRED IMPORTED_TARGET grpc++)

if(NOT TARGET protobuf)
  add_library(protobuf INTERFACE IMPORTED)
  target_link_libraries(protobuf INTERFACE PkgConfig::PROTOBUF)
endif()

if(NOT TARGET grpcpp)
  add_library(grpcpp INTERFACE IMPORTED)
  target_link_libraries(grpcpp INTERFACE PkgConfig::GRPCPP)
endif()

# wire up dependency search paths.
set(COMMON_INCLUDE_DIRS "${OMNISTORE_GENERATED_ROOT}" "${PROJECT_SOURCE_DIR}/src/chunkserver/")
list(APPEND CMAKE_PREFIX_PATH "${OMNISTORE_DEPS_INSTALL_DIR}")
set(BASE_LD_FLAGS "${BASE_LD_FLAGS} -L${OMNISTORE_DEPS_INSTALL_DIR}/lib")
# ExternalProject completion stamps live in the host-mounted build directory,
# while the install prefix is commonly a Docker volume.  A newly created
# install volume can therefore be empty even though the dependency build tree
# already has a completed stamp.  Re-install the already-built CMake projects
# into the selected prefix before package discovery in that case.
function(restore_dependency_install dependency_name package_config)
  if(EXISTS "${OMNISTORE_DEPS_INSTALL_DIR}/${package_config}")
    return()
  endif()

  set(dependency_build_dir
      "${OMNISTORE_DEPS_BUILD_DIR}/${dependency_name}-prefix/src/${dependency_name}-build")
  if(NOT EXISTS "${dependency_build_dir}/cmake_install.cmake")
    return()
  endif()

  message(STATUS "Restoring ${dependency_name} install into ${OMNISTORE_DEPS_INSTALL_DIR}")
  execute_process(
    COMMAND ${CMAKE_COMMAND} --install "${dependency_build_dir}"
            --prefix "${OMNISTORE_DEPS_INSTALL_DIR}"
    RESULT_VARIABLE restore_result)
  if(restore_result)
    message(FATAL_ERROR "Failed to restore ${dependency_name}: ${restore_result}")
  endif()
endfunction()

restore_dependency_install(
  prometheus_cpp
  lib/cmake/prometheus-cpp/prometheus-cpp-config.cmake)
restore_dependency_install(
  opentelemetry_cpp
  lib/cmake/opentelemetry-cpp/opentelemetry-cpp-config.cmake)

find_package(prometheus-cpp CONFIG REQUIRED)
find_package(opentelemetry-cpp CONFIG REQUIRED)

include(compile_library)
add_subdirectory(src)
add_subdirectory(tests)
