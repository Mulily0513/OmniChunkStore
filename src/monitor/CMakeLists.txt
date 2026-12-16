# Copyright (c) 2023-2024 ChinaUnicom
# omnistore is licensed under Mulan PSL v2.

set(OMNISTORE_BIN_DIR "${CMAKE_BINARY_DIR}/bin")
set(MONITOR_GO_SOURCES
  "${PROJECT_SOURCE_DIR}/go.mod"
  "${PROJECT_SOURCE_DIR}/go.sum"
  "${PROJECT_SOURCE_DIR}/src/monitor/go.mod"
  "${PROJECT_SOURCE_DIR}/src/monitor/go.sum"
  "${PROJECT_SOURCE_DIR}/src/monitor/config/settings/schema.json"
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
install(PROGRAMS "${OMNISTORE_BIN_DIR}/monitor" DESTINATION bin)

set(OMNISTORECTL_GO_SOURCES
  "${PROJECT_SOURCE_DIR}/go.mod"
  "${PROJECT_SOURCE_DIR}/go.sum"
  "${PROJECT_SOURCE_DIR}/src/monitor/go.mod"
  "${PROJECT_SOURCE_DIR}/src/monitor/go.sum"
  "${PROJECT_SOURCE_DIR}/src/monitor/transport/protocol/generated/messages.pb.go"
)
file(GLOB_RECURSE OMNISTORECTL_PACKAGE_SOURCES CONFIGURE_DEPENDS
  "${PROJECT_SOURCE_DIR}/cmd/omnistorectl/*.go")
list(APPEND OMNISTORECTL_GO_SOURCES ${OMNISTORECTL_PACKAGE_SOURCES})

omnistore_add_go_binary(
  omnistorectl
  ./cmd/omnistorectl
  "${OMNISTORE_BIN_DIR}/omnistorectl"
  SOURCES ${OMNISTORECTL_GO_SOURCES})
install(PROGRAMS "${OMNISTORE_BIN_DIR}/omnistorectl" DESTINATION bin)
