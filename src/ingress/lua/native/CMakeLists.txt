cmake_minimum_required(VERSION 3.10)
project(rgw_tiering_rados C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)

add_compile_options(-Wall -Wextra -Wpedantic -fPIC)

# Target Lua version (defaults to 5.4 for Reef on CentOS/RHEL, supports 5.3)
set(LUA_VERSION "5.4" CACHE STRING "Target Lua version (e.g. 5.4, 5.3)")

# Find Lua development headers
if(NOT LUA_INCLUDE_DIR)
    find_package(PkgConfig QUIET)
    if(PKG_CONFIG_FOUND)
        pkg_check_modules(LUA QUIET
            lua${LUA_VERSION}
            lua-${LUA_VERSION}
            lua5.4
            lua-5.4
            lua5.3
            lua-5.3
            lua
        )
    endif()
    if(NOT LUA_FOUND)
        find_package(Lua ${LUA_VERSION} QUIET)
        if(NOT LUA_FOUND)
            find_package(Lua QUIET)
        endif()
    endif()
endif()

if(NOT LUA_INCLUDE_DIRS AND NOT LUA_INCLUDE_DIR)
    message(FATAL_ERROR "Lua headers not found. Please install liblua5.4-dev / liblua5.3-dev or specify LUA_INCLUDE_DIR.")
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

# On Linux, Lua C modules loaded via package.loadlib resolve lua_* symbols directly from
# the host process (radosgw). Linking liblua directly into the module embeds distro-specific
# sonames (e.g. liblua5.4.so.0 on Ubuntu vs liblua-5.4.so on CentOS/RHEL/Fedora).
# Only link librados by default for clean cross-distro runtime compatibility.
target_link_libraries(rgw_tiering_rados PRIVATE
    ${LIBRADOS_LIBRARY}
)

if(APPLE)
    set_target_properties(rgw_tiering_rados PROPERTIES
        LINK_FLAGS "-undefined dynamic_lookup"
    )
elseif(LINK_LUA AND LUA_LIBRARIES)
    target_link_libraries(rgw_tiering_rados PRIVATE ${LUA_LIBRARIES})
endif()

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
