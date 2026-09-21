cmake_minimum_required(VERSION 3.10)
project(rgw_tiering_sender C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)

add_compile_options(-Wall -Wextra -Wpedantic -fPIC)

# Target Lua version (defaults to 5.3 for Ceph Reef on Ubuntu 22.04 LTS, supports 5.4)
set(LUA_VERSION "5.3" CACHE STRING "Target Lua version for RGW (e.g. 5.3 or 5.4)")

# Find Lua development headers if not explicitly specified via LUA_INCLUDE_DIR
if(NOT LUA_INCLUDE_DIR)
    find_package(PkgConfig QUIET)
    if(PKG_CONFIG_FOUND)
        pkg_check_modules(LUA QUIET
            lua${LUA_VERSION}
            lua-${LUA_VERSION}
        )
    endif()
    if(NOT LUA_FOUND)
        find_package(Lua ${LUA_VERSION} EXACT QUIET)
    endif()
    if(LUA_FOUND)
        set(LUA_INCLUDE_DIR ${LUA_INCLUDE_DIRS})
    endif()
endif()

# Standalone pure C unit test target (requires NO Lua or Ceph headers)
enable_testing()
add_executable(native_sender_test
    ../tests/native_sender_test.c
    access_wire.c
)
target_include_directories(native_sender_test PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
)
add_test(NAME native_sender_test COMMAND native_sender_test)

# Build Lua C module rgw_tiering_sender.so
if(LUA_INCLUDE_DIR OR LUA_INCLUDE_DIRS)
    add_library(rgw_tiering_sender MODULE
        rgw_tiering_sender.c
        access_wire.c
    )
    set_target_properties(rgw_tiering_sender PROPERTIES
        PREFIX ""
        OUTPUT_NAME "rgw_tiering_sender"
        C_VISIBILITY_PRESET hidden
        VISIBILITY_INLINES_HIDDEN ON
    )
    target_include_directories(rgw_tiering_sender PRIVATE
        ${LUA_INCLUDE_DIR}
        ${LUA_INCLUDE_DIRS}
        ${CMAKE_CURRENT_SOURCE_DIR}
    )
    if(APPLE)
        set_target_properties(rgw_tiering_sender PROPERTIES
            LINK_FLAGS "-undefined dynamic_lookup"
        )
    endif()
else()
    message(STATUS "LUA_INCLUDE_DIR not found. native_sender_test will build, but rgw_tiering_sender module requires -DLUA_INCLUDE_DIR=/path/to/lua/include.")
endif()
