cmake_minimum_required(VERSION 3.10)
project(rgw_tiering_rados C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)

add_compile_options(-Wall -Wextra -Wpedantic -fPIC)

# Find Lua 5.3 development headers and libraries
if(NOT LUA_INCLUDE_DIR)
    find_package(PkgConfig QUIET)
    if(PKG_CONFIG_FOUND)
        pkg_check_modules(LUA QUIET lua5.3 lua-5.3)
    endif()
    if(NOT LUA_FOUND)
        find_package(Lua 5.3 EXACT REQUIRED)
    endif()
endif()

# Find Ceph librados C headers and library
if(NOT LIBRADOS_INCLUDE_DIR)
    find_path(LIBRADOS_INCLUDE_DIR rados/librados.h)
    if(NOT LIBRADOS_INCLUDE_DIR)
        message(FATAL_ERROR "librados.h not found. Please specify LIBRADOS_INCLUDE_DIR.")
    endif()
endif()

if(NOT LIBRADOS_LIBRARY)
    find_library(LIBRADOS_LIBRARY NAMES rados librados.so.2)
    if(NOT LIBRADOS_LIBRARY)
        message(FATAL_ERROR "librados library not found. Please specify LIBRADOS_LIBRARY.")
    endif()
endif()

# Standalone Lua C MODULE target: produces rgw_tiering_rados.so without "lib" prefix
add_library(rgw_tiering_rados MODULE
    rgw_tiering_rados.c
    counter_codec.c
)

set_target_properties(rgw_tiering_rados PROPERTIES
    PREFIX ""
    OUTPUT_NAME "rgw_tiering_rados"
    C_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
)

target_include_directories(rgw_tiering_rados PRIVATE
    ${LUA_INCLUDE_DIRS}
    ${LUA_INCLUDE_DIR}
    ${LIBRADOS_INCLUDE_DIR}
    ${CMAKE_CURRENT_SOURCE_DIR}
)

target_link_libraries(rgw_tiering_rados PRIVATE
    ${LUA_LIBRARIES}
    ${LIBRADOS_LIBRARY}
)

# Pure C counter codec unit test target
enable_testing()
add_executable(native_counter_test
    ../tests/native_counter_test.c
    counter_codec.c
)
target_include_directories(native_counter_test PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
)
add_test(NAME native_counter_test COMMAND native_counter_test)
