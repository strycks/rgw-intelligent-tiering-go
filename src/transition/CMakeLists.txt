# SPDX-License-Identifier: LGPL-2.1-or-later
# Spec: docs/PLANS/transition-lookup/PLAN_v1.md §3, §7
cmake_minimum_required(VERSION 3.18)

if(NOT RGW_TRANSITIOND_INSIDE_CEPH)
  project(rgw_tier_transitiond_pure CXX)
  set(CMAKE_CXX_STANDARD 20)
  set(CMAKE_CXX_STANDARD_REQUIRED ON)

  add_compile_options(-Wall -Wextra -Wpedantic -Werror)

  option(TRANSITIOND_SANITIZE "Enable Address and Undefined sanitizers" OFF)
  option(TRANSITIOND_TSAN "Enable ThreadSanitizer" OFF)
  if(TRANSITIOND_SANITIZE AND TRANSITIOND_TSAN)
    message(FATAL_ERROR "TRANSITIOND_SANITIZE and TRANSITIOND_TSAN cannot be enabled simultaneously")
  endif()
  if(TRANSITIOND_SANITIZE)
    add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address,undefined)
  endif()
  if(TRANSITIOND_TSAN)
    add_compile_options(-fsanitize=thread -g -O1 -include ${CMAKE_CURRENT_SOURCE_DIR}/daemon/tsan_undef.h)
    add_link_options(-fsanitize=thread)
  endif()

  include_directories("${CMAKE_CURRENT_SOURCE_DIR}")

  add_library(transitiond_pure STATIC
    daemon/protocol.cc
    daemon/config.cc
    daemon/inflight.cc
    daemon/classify.cc
    daemon/socket_io.cc
    daemon/metrics.cc
    daemon/json_line.cc
    daemon/log_sink.cc
    daemon/signals.cc
    daemon/index_lookup.cc
  )

  enable_testing()

  add_executable(protocol_test tests/protocol_test.cc)
  target_link_libraries(protocol_test PRIVATE transitiond_pure)
  add_test(NAME protocol_test COMMAND protocol_test)

  add_executable(config_test tests/config_test.cc)
  target_compile_definitions(config_test PRIVATE TRANSITIOND_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}")
  target_link_libraries(config_test PRIVATE transitiond_pure)
  add_test(NAME config_test COMMAND config_test)

  add_executable(inflight_test tests/inflight_test.cc)
  target_link_libraries(inflight_test PRIVATE transitiond_pure)
  add_test(NAME inflight_test COMMAND inflight_test)

  add_executable(bounded_queue_test tests/bounded_queue_test.cc)
  add_test(NAME bounded_queue_test COMMAND bounded_queue_test)

  add_executable(classify_test tests/classify_test.cc)
  target_link_libraries(classify_test PRIVATE transitiond_pure)
  add_test(NAME classify_test COMMAND classify_test)

  add_executable(socket_io_test tests/socket_io_test.cc)
  target_link_libraries(socket_io_test PRIVATE transitiond_pure)
  add_test(NAME socket_io_test COMMAND socket_io_test)

  add_executable(metrics_test tests/metrics_test.cc)
  target_link_libraries(metrics_test PRIVATE transitiond_pure)
  add_test(NAME metrics_test COMMAND metrics_test)

  add_executable(index_lookup_test tests/index_lookup_test.cc)
  target_link_libraries(index_lookup_test PRIVATE transitiond_pure)
  add_test(NAME index_lookup_test COMMAND index_lookup_test)

  add_executable(json_line_test tests/json_line_test.cc)
  target_link_libraries(json_line_test PRIVATE transitiond_pure)
  add_test(NAME json_line_test COMMAND json_line_test)

  add_executable(log_sink_test tests/log_sink_test.cc)
  target_link_libraries(log_sink_test PRIVATE transitiond_pure)
  add_test(NAME log_sink_test COMMAND log_sink_test)

  add_executable(stop_signal_test tests/stop_signal_test.cc)
  target_link_libraries(stop_signal_test PRIVATE transitiond_pure)
  add_test(NAME stop_signal_test COMMAND stop_signal_test)

  add_executable(test_hooks_test tests/test_hooks_test.cc daemon/test_hooks.cc)
  target_compile_definitions(test_hooks_test PRIVATE TRANSITIOND_TEST_HOOKS=1)
  target_link_libraries(test_hooks_test PRIVATE transitiond_pure)
  add_test(NAME test_hooks_test COMMAND test_hooks_test)

  add_executable(signals_test tests/signals_test.cc)
  target_link_libraries(signals_test PRIVATE transitiond_pure)
  add_test(NAME signals_test COMMAND signals_test)

  # log_sink_alloc_test overrides global operator new/delete for fault injection.
  # This conflicts with AddressSanitizer and ThreadSanitizer memory interception.
  # Therefore, it is only registered in standard (non-sanitizer) builds.
  if(NOT TRANSITIOND_SANITIZE AND NOT TRANSITIOND_TSAN)
    add_executable(log_sink_alloc_test tests/log_sink_alloc_test.cc)
    target_link_libraries(log_sink_alloc_test PRIVATE transitiond_pure)
    add_test(NAME log_sink_alloc_test COMMAND log_sink_alloc_test)
  endif()

  return()
endif()

# Inside Ceph build mode (Section 16.2 / FIX-01 / FIX-07)
set(RGW_TRANSITIOND_SOURCES
  daemon/main.cc
  daemon/sal_backend.cc
  daemon/protocol.cc
  daemon/config.cc
  daemon/inflight.cc
  daemon/classify.cc
  daemon/socket_io.cc
  daemon/metrics.cc
  daemon/json_line.cc
  daemon/log_sink.cc
  daemon/signals.cc
  daemon/test_hooks.cc
  daemon/index_lookup.cc
)

add_executable(rgw-tier-transitiond ${RGW_TRANSITIOND_SOURCES})
add_executable(rgw-tier-transitiond-testhooks EXCLUDE_FROM_ALL ${RGW_TRANSITIOND_SOURCES})
target_compile_definitions(rgw-tier-transitiond-testhooks PRIVATE TRANSITIOND_TEST_HOOKS=1)

set(RGW_INDEX_PENDING_TOOL_SOURCES
  tests/tools/index_pending_tool.cc
  daemon/sal_backend.cc
  daemon/config.cc
  daemon/protocol.cc
  daemon/classify.cc
  daemon/inflight.cc
  daemon/test_hooks.cc
  daemon/index_lookup.cc
  daemon/metrics.cc
  daemon/json_line.cc
)

add_executable(rgw-tier-index-pending-tool EXCLUDE_FROM_ALL ${RGW_INDEX_PENDING_TOOL_SOURCES})

foreach(tgt rgw-tier-transitiond rgw-tier-transitiond-testhooks rgw-tier-index-pending-tool)
  target_compile_definitions(${tgt} PRIVATE "-DCLS_CLIENT_HIDE_IOCTX")
  target_include_directories(${tgt} PRIVATE
    "${CMAKE_CURRENT_SOURCE_DIR}"
    "${CMAKE_SOURCE_DIR}/src/rgw"
    "${CMAKE_SOURCE_DIR}/src/rgw/driver/rados")
endforeach()

function(rgw_transitiond_finalize)
  foreach(tgt rgw-tier-transitiond rgw-tier-transitiond-testhooks rgw-tier-index-pending-tool)
    foreach(property COMPILE_DEFINITIONS COMPILE_OPTIONS INCLUDE_DIRECTORIES
                     SYSTEM_INCLUDE_DIRECTORIES)
      get_target_property(value radosgw-admin ${property})
      if(value AND NOT value MATCHES "-NOTFOUND$")
        set_property(TARGET ${tgt} APPEND PROPERTY
          ${property} "${value}")
      endif()
      get_property(directory_value DIRECTORY "${CMAKE_SOURCE_DIR}/src/rgw"
        PROPERTY ${property})
      if(directory_value)
        set_property(TARGET ${tgt} APPEND PROPERTY
          ${property} "${directory_value}")
      endif()
    endforeach()

    get_target_property(cxx_standard radosgw-admin CXX_STANDARD)
    if(cxx_standard AND NOT cxx_standard MATCHES "-NOTFOUND$")
      set_property(TARGET ${tgt} PROPERTY
        CXX_STANDARD "${cxx_standard}")
    endif()

    target_link_libraries(${tgt}
      rgw_a librados
      cls_rgw_client cls_otp_client cls_lock_client cls_refcount_client
      cls_log_client cls_timeindex_client
      cls_version_client cls_user_client
      global ${LIB_RESOLV}
      OATH::OATH
      ${CURL_LIBRARIES} ${EXPAT_LIBRARIES} ${BLKID_LIBRARIES})
  endforeach()
endfunction()

cmake_language(DEFER DIRECTORY "${CMAKE_SOURCE_DIR}"
  CALL rgw_transitiond_finalize)
