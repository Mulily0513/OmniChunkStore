include_guard(GLOBAL)

include(CMakeParseArguments)

find_program(OMNISTORE_GO_EXECUTABLE go REQUIRED)

function(omnistore_add_go_binary target_name package_path output_path)
  cmake_parse_arguments(GO_BINARY "" "" "SOURCES" ${ARGN})

  get_filename_component(output_dir "${output_path}" DIRECTORY)
  file(MAKE_DIRECTORY "${output_dir}")

  add_custom_command(
    OUTPUT "${output_path}"
    COMMAND "${OMNISTORE_GO_EXECUTABLE}" build -o "${output_path}" "${package_path}"
    WORKING_DIRECTORY "${PROJECT_SOURCE_DIR}"
    DEPENDS ${GO_BINARY_SOURCES}
    COMMENT "Building Go binary ${target_name}"
    VERBATIM
  )

  add_custom_target(${target_name} ALL DEPENDS "${output_path}")
endfunction()
