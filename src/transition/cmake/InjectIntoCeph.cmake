# SPDX-License-Identifier: LGPL-2.1-or-later
# Inject rgw-tier-transitiond into the Ceph v18.2.5 CMake build graph without modifying Ceph.
# Evaluated globally via CMAKE_PROJECT_ceph_INCLUDE or CMAKE_PROJECT_INCLUDE.

get_property(RGW_TRANSITIOND_INJECTED GLOBAL
  PROPERTY RGW_TRANSITIOND_INJECTED)
if(NOT RGW_TRANSITIOND_INJECTED)
  set_property(GLOBAL PROPERTY RGW_TRANSITIOND_INJECTED TRUE)
  get_filename_component(RGW_TRANSITIOND_DIR
    "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
  set(RGW_TRANSITIOND_DIR "${RGW_TRANSITIOND_DIR}" CACHE INTERNAL
    "External RGW tier transition daemon source directory")
  set(RGW_TRANSITIOND_INSIDE_CEPH ON CACHE INTERNAL
    "Building rgw-tier-transitiond inside Ceph")
  add_subdirectory("${RGW_TRANSITIOND_DIR}"
    "${CMAKE_BINARY_DIR}/rgw-tier-transitiond")
endif()
