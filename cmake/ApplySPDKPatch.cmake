# Retain the original fork's source while using the upstream GitHub
# repository and its pinned upstream submodules.
if(DEFINED FORK_PATCH_FILE)
  execute_process(COMMAND git apply --cached --reverse --check "${FORK_PATCH_FILE}"
    WORKING_DIRECTORY "${SOURCE_DIR}" RESULT_VARIABLE fork_applied
    OUTPUT_QUIET ERROR_QUIET)
  if(NOT fork_applied EQUAL 0)
    execute_process(COMMAND git apply --index --whitespace=nowarn "${FORK_PATCH_FILE}"
      WORKING_DIRECTORY "${SOURCE_DIR}" RESULT_VARIABLE fork_result ERROR_VARIABLE fork_error)
    if(NOT fork_result EQUAL 0)
      message(FATAL_ERROR "Cannot apply OmniStore SPDK compatibility patch: ${fork_error}")
    endif()
  endif()
endif()

# Add the missing io_uring Flush operation. fdatasync persists device-file data
# and the filesystem metadata needed to read it, including newly allocated
# sparse extents. BlobStore records are device-file data, not inode timestamps.
function(apply_flush_patch)
  execute_process(COMMAND git apply --reverse --check "${PATCH_FILE}"
    WORKING_DIRECTORY "${SOURCE_DIR}" RESULT_VARIABLE already_applied
    OUTPUT_QUIET ERROR_QUIET)
  if(already_applied EQUAL 0)
    return()
  endif()

  # Upgrade the previous fsync patch in an existing dependency build cache. Only
  # accept the exact legacy statement and validate the entire resulting patch;
  # unknown edits must fail, never silently skip the durability implementation.
  set(uring_source "${SOURCE_DIR}/module/bdev/uring/bdev_uring.c")
  file(READ "${uring_source}" original)
  set(legacy "io_uring_prep_fsync(sqe, uring->fd, 0);")
  set(current "io_uring_prep_fsync(sqe, uring->fd, IORING_FSYNC_DATASYNC);")
  string(FIND "${original}" "${legacy}" legacy_pos)
  if(NOT legacy_pos EQUAL -1)
    string(REPLACE "${legacy}" "${current}" upgraded "${original}")
    file(WRITE "${uring_source}" "${upgraded}")
    execute_process(COMMAND git apply --reverse --check "${PATCH_FILE}"
      WORKING_DIRECTORY "${SOURCE_DIR}" RESULT_VARIABLE upgraded_applied
      OUTPUT_QUIET ERROR_QUIET)
    if(upgraded_applied EQUAL 0)
      return()
    endif()
    file(WRITE "${uring_source}" "${original}")
    set(spdk_patch_error "SPDK io_uring Flush cache has unexpected edits" PARENT_SCOPE)
    return()
  endif()
  execute_process(COMMAND git apply "${PATCH_FILE}"
    WORKING_DIRECTORY "${SOURCE_DIR}" RESULT_VARIABLE result ERROR_VARIABLE error)
  if(NOT result EQUAL 0)
    set(spdk_patch_error "SPDK io_uring Flush patch could not be applied: ${error}" PARENT_SCOPE)
  endif()
endfunction()

# CQ support is layered on the durability patch. Normalize only an exactly
# recognized CQ patch before checking Flush, whose context CQ modifies. Restore
# the original file on any failure; unknown dependency edits must never be lost.
set(uring_source "${SOURCE_DIR}/module/bdev/uring/bdev_uring.c")
file(READ "${uring_source}" source_before_patches)
set(spdk_patch_error "")
if(DEFINED CQ_PATCH_FILE)
  execute_process(COMMAND git apply --reverse --check "${CQ_PATCH_FILE}"
    WORKING_DIRECTORY "${SOURCE_DIR}" RESULT_VARIABLE cq_applied
    OUTPUT_QUIET ERROR_QUIET)
  if(cq_applied EQUAL 0)
    execute_process(COMMAND git apply --reverse "${CQ_PATCH_FILE}"
      WORKING_DIRECTORY "${SOURCE_DIR}" RESULT_VARIABLE result ERROR_VARIABLE error)
    if(NOT result EQUAL 0)
      set(spdk_patch_error "SPDK io_uring CQ normalization failed: ${error}")
    endif()
  endif()
endif()
if(NOT spdk_patch_error)
  apply_flush_patch()
endif()
if(NOT spdk_patch_error AND DEFINED CQ_PATCH_FILE)
  execute_process(COMMAND git apply "${CQ_PATCH_FILE}"
    WORKING_DIRECTORY "${SOURCE_DIR}" RESULT_VARIABLE result ERROR_VARIABLE error)
  if(NOT result EQUAL 0)
    set(spdk_patch_error "SPDK io_uring CQ patch could not be applied: ${error}")
  endif()
endif()
if(spdk_patch_error)
  file(WRITE "${uring_source}" "${source_before_patches}")
  message(FATAL_ERROR "${spdk_patch_error}")
endif()
