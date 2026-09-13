# Copyright (c) 2023-2024 ChinaUnicom
# omnistore is licensed under Mulan PSL v2.

set(OMNISTORE_BIN_DIR "${CMAKE_BINARY_DIR}/bin")
set(MONITOR_GO_SOURCES
  "${PROJECT_SOURCE_DIR}/go.mod"
  "${PROJECT_SOURCE_DIR}/go.sum"
  "${PROJECT_SOURCE_DIR}/src/monitor/go.mod"
  "${PROJECT_SOURCE_DIR}/src/monitor/go.sum"
  "${PROJECT_SOURCE_DIR}/cmd/monitor/main.go"
)
file(GLOB_RECURSE MONITOR_PACKAGE_SOURCES CONFIGURE_DEPENDS
  "${PROJECT_SOURCE_DIR}/src/monitor/*.go")
list(APPEND MONITOR_GO_SOURCES ${MONITOR_PACKAGE_SOURCES})

omnistore_add_go_binary(
  omnistore_monitor
  ./cmd/monitor
  "${OMNISTORE_BIN_DIR}/monitor"
  SOURCES ${MONITOR_GO_SOURCES})
add_dependencies(omnistore_monitor omnistore_protocol_go)
install(PROGRAMS "${OMNISTORE_BIN_DIR}/monitor" DESTINATION bin)

set(ADMIN_GO_SOURCES
  "${PROJECT_SOURCE_DIR}/go.mod"
  "${PROJECT_SOURCE_DIR}/go.sum"
  "${PROJECT_SOURCE_DIR}/cmd/admin/main.go"
)
file(GLOB_RECURSE ADMIN_PACKAGE_SOURCES CONFIGURE_DEPENDS
  "${PROJECT_SOURCE_DIR}/cmd/admin/*.go")
list(APPEND ADMIN_GO_SOURCES ${ADMIN_PACKAGE_SOURCES})

omnistore_add_go_binary(
  omnistore_admin
  ./cmd/admin
  "${OMNISTORE_BIN_DIR}/admin"
  SOURCES ${ADMIN_GO_SOURCES})
add_dependencies(omnistore_admin omnistore_protocol_go)
install(PROGRAMS "${OMNISTORE_BIN_DIR}/admin" DESTINATION bin)
