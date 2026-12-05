# Copyright (c) 2023-2024 ChinaUnicom
# omnistore is licensed under Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
#          http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
# EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
# MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
# See the Mulan PSL v2 for more details.

find_package (PkgConfig REQUIRED)

include (FindPackageHandleStandardArgs)

set(spdk_FIND_COMPONENTS
  bdev
  bdev_uring
  event_bdev
  event_accel
  event_vmd
  event_sock
  accel
  init
  blobfs
  blob
  env_dpdk
  event
  ftl
  iscsi
  json
  jsonrpc
  log
  lvol
  nvme
  thread
  )

set(spdk_FIND_SYSLIBS_COMPONENT syslibs)
if(OMNISTORE_ENABLE_OCF)
  list(APPEND spdk_FIND_COMPONENTS bdev_ocf)
endif()

set (spdk_INCLUDE_DIR)
set (spdk_STATIC_LINK_DIRECTORIES)
set (tmp_spdk_static_link_opts)
set (spdk_static_link_opts)
set (spdk_lib_vars)
set (spdk_archive_dependencies)

function(find_spdk_component component)
  pkg_check_modules (spdk_${component} spdk_${component}) # QUIET
  set (prefix spdk_${component}_STATIC)
  list (APPEND spdk_lib_vars ${prefix}_LIBRARIES)
  set (spdk_lib_vars ${spdk_lib_vars} PARENT_SCOPE)
  if (NOT spdk_${component}_FOUND)
    return()
  endif()
  add_library (spdk::${component} INTERFACE IMPORTED)

  message(STATUS "\nspdk::component: " spdk::${component})
  message(STATUS "prefix: " ${prefix})
  message(STATUS ${prefix} "_LIBRARIES: " ${${prefix}_LIBRARIES})

  # add the dependencies of the linked SPDK libraries if any
  foreach (spdk_lib ${${prefix}_LIBRARIES} )
    foreach (dep ${_${spdk_lib}_deps})
      find_package (${dep} QUIET)
      if (NOT ${dep}_FOUND)
        continue ()
      endif ()
      if (NOT ${dep} IN_LIST "${${prefix}_LIBRARIES}")
        list (APPEND ${prefix}_LIBRARIES ${dep})
      endif ()
    endforeach ()
  endforeach ()

  set_target_properties (spdk::${component}
    PROPERTIES
      INTERFACE_COMPILE_OPTIONS ${${prefix}_CFLAGS}
      INTERFACE_INCLUDE_DIRECTORIES ${${prefix}_INCLUDE_DIRS}
      INTERFACE_LINK_OPTIONS "-Wl,--whole-archive;${${prefix}_LDFLAGS};-Wl,--no-whole-archive"
      INTERFACE_LINK_LIBRARIES "${${prefix}_LIBRARIES}"
      INTERFACE_LINK_DIRECTORIES "${${prefix}_LIBRARY_DIRS}")

  # -l flags inside LINK_OPTIONS do not give CMake file dependencies. Track
  # resolved archives so installing a patched SPDK triggers a real relink.
  foreach(spdk_lib ${${prefix}_LIBRARIES})
    if(IS_ABSOLUTE "${spdk_lib}" AND EXISTS "${spdk_lib}")
      list(APPEND spdk_archive_dependencies "${spdk_lib}")
    else()
      foreach(spdk_lib_dir ${${prefix}_LIBRARY_DIRS})
        if(EXISTS "${spdk_lib_dir}/lib${spdk_lib}.a")
          list(APPEND spdk_archive_dependencies "${spdk_lib_dir}/lib${spdk_lib}.a")
          break()
        endif()
      endforeach()
    endif()
  endforeach()
  set(spdk_archive_dependencies "${spdk_archive_dependencies}" PARENT_SCOPE)

  message(STATUS ${prefix} "_CFLAGS: " ${${prefix}_CFLAGS})
  message(STATUS ${prefix} "_INCLUDE_DIRS: " ${${prefix}_INCLUDE_DIRS})
  message(STATUS ${prefix} "_LDFLAGS: " ${${prefix}_LDFLAGS})
  message(STATUS ${prefix} "_LIBRARIES: " ${${prefix}_LIBRARIES})

  set (tmp_spdk_static_link_opts "${${prefix}_LDFLAGS}" PARENT_SCOPE)
  set (spdk_INCLUDE_DIR ${${prefix}_INCLUDE_DIRS} PARENT_SCOPE)
  set (spdk_STATIC_LINK_DIRECTORIES ${${prefix}_LIBRARY_DIRS} PARENT_SCOPE)
endfunction()

# FIXME: keep this calling sort or error
find_spdk_component(${spdk_FIND_SYSLIBS_COMPONENT})
set(spdk_syslibs_link_opts ${tmp_spdk_static_link_opts})

# SPDK's bdev_uring pkg-config file does not expose liburing as a
# transitive dependency. Keep it in the final link line explicitly so
# applications that link the static SPDK libraries resolve bdev_uring's
# io_uring symbols.
unset(SPDK_URING_LIBRARY CACHE)
find_library(SPDK_URING_LIBRARY NAMES uring
  HINTS "${OMNISTORE_DEPS_INSTALL_DIR}/lib"
  NO_DEFAULT_PATH)
if (NOT SPDK_URING_LIBRARY)
  find_library(SPDK_URING_LIBRARY NAMES uring)
endif()
if (NOT SPDK_URING_LIBRARY)
  message(FATAL_ERROR "SPDK bdev_uring was requested, but liburing was not found")
endif()
list(APPEND spdk_syslibs_link_opts ${SPDK_URING_LIBRARY})

set (tmp_spdk_static_link_opts "")
foreach (component ${spdk_FIND_COMPONENTS})
  find_spdk_component(${component})
  list (APPEND spdk_static_link_opts ${tmp_spdk_static_link_opts})
endforeach ()

if (spdk_INCLUDE_DIR AND EXISTS "${spdk_INCLUDE_DIR}/spdk/version.h")
  foreach(ver "MAJOR" "MINOR" "PATCH")
    file(STRINGS "${spdk_INCLUDE_DIR}/spdk/version.h" spdk_VER_${ver}_LINE
      REGEX "^#define[ \t ]+SPDK_VERSION_${ver}[ \t]+[0-9]+$")
    string(REGEX REPLACE "^#define[ \t]+SPDK_VERSION_${ver}[ \t]+([0-9]+)$"
      "\\1" spdk_VERSION_${ver} "${spdk_VER_${ver}_LINE}")
    unset(${spdk_VER_${ver}_LINE})
  endforeach()
  set(spdk_VERSION_STRING
    "${spdk_VERSION_MAJOR}.${spdk_VERSION_MINOR}.${spdk_VERSION_PATCH}")
endif ()

list(REMOVE_DUPLICATES spdk_lib_vars)
find_package_handle_standard_args (spdk
  REQUIRED_VARS
    spdk_INCLUDE_DIR
    spdk_STATIC_LINK_DIRECTORIES
    ${spdk_lib_vars}
  VERSION_VAR
    spdk_VERSION_STRING)

if (spdk_FOUND AND NOT (TARGET spdk::spdk))
  if(OMNISTORE_ENABLE_OCF)
    find_library(SPDK_OCFENV_LIBRARY NAMES spdk_ocfenv
      HINTS "${OMNISTORE_DEPS_INSTALL_DIR}/lib" "${OMNISTORE_SPDK_BUILD_DIR}/lib"
      NO_DEFAULT_PATH)
    if(NOT SPDK_OCFENV_LIBRARY OR NOT spdk_bdev_ocf_FOUND)
      message(FATAL_ERROR "OMNISTORE_ENABLE_OCF requires SPDK built with --with-ocf")
    endif()
    list(APPEND spdk_static_link_opts ${SPDK_OCFENV_LIBRARY})
    list(APPEND spdk_archive_dependencies ${SPDK_OCFENV_LIBRARY})
  endif()
  set (whole_archive_link_opts
    -Wl,--whole-archive -Wl,-Bstatic ${spdk_static_link_opts} -Wl,--no-whole-archive -Wl,-Bdynamic ${spdk_syslibs_link_opts})
  add_library (spdk::spdk INTERFACE IMPORTED)
  list(APPEND spdk_archive_dependencies ${SPDK_URING_LIBRARY})
  list(REMOVE_DUPLICATES spdk_archive_dependencies)
  set_target_properties (spdk::spdk
    PROPERTIES
      INTERFACE_COMPILE_OPTIONS "${spdk_PC_STATIC_bdev_CFLAGS}"
      INTERFACE_INCLUDE_DIRECTORIES "${spdk_INCLUDE_DIR}"
      INTERFACE_LINK_OPTIONS "${whole_archive_link_opts}"
      INTERFACE_LINK_DEPENDS "${spdk_archive_dependencies}"
      INTERFACE_LINK_DIRECTORIES "${spdk_STATIC_LINK_DIRECTORIES}")
endif ()
