#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <stdbool.h>
#include <errno.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <ctype.h>

#include <lua.h>
#include <lauxlib.h>
#include <lualib.h>

#include "access_wire.h"

#if defined(__GNUC__) && __GNUC__ >= 4
#define RGW_TIERING_EXPORT __attribute__((visibility("default")))
#else
#define RGW_TIERING_EXPORT
#endif

static bool str_case_equals_ascii(const char *a, size_t a_len, const char *b) {
    size_t b_len = strlen(b);
    if (a_len != b_len) return false;
    for (size_t i = 0; i < a_len; ++i) {
        if (tolower((unsigned char)a[i]) != tolower((unsigned char)b[i])) {
            return false;
        }
    }
    return true;
}

static int push_result(lua_State *L, bool ok, const char *code, int err_num) {
    lua_pushboolean(L, ok ? 1 : 0);
    lua_pushstring(L, code ? code : "");
    lua_pushinteger(L, (lua_Integer)(err_num > 0 ? err_num : 0));
    return 3;
}

/*
 * record_access(Request, cfg)
 * Returns:
 *   true, "sent", 0
 *   false, "skipped", 0
 *   false, stable_error_code, positive_errno_or_0
 */
static int l_record_access(lua_State *L) {
    if (lua_gettop(L) < 2) {
        return push_result(L, false, "invalid_arguments", 0);
    }
    if (!lua_istable(L, 1) || !lua_istable(L, 2)) {
        return push_result(L, false, "invalid_arguments", 0);
    }

    /* 1. Filter: Request.RGWOp == "get_obj" */
    lua_getfield(L, 1, "RGWOp");
    size_t rgw_op_len = 0;
    const char *rgw_op = lua_tolstring(L, -1, &rgw_op_len);
    if (!rgw_op || rgw_op_len != 7 || memcmp(rgw_op, "get_obj", 7) != 0) {
        lua_pop(L, 1);
        return push_result(L, false, "skipped", 0);
    }
    lua_pop(L, 1);

    /* 2. Filter: HTTP.Method == GET (case-insensitive) */
    lua_getfield(L, 1, "HTTP");
    if (!lua_istable(L, -1)) {
        lua_pop(L, 1);
        return push_result(L, false, "skipped", 0);
    }
    lua_getfield(L, -1, "Method");
    size_t method_len = 0;
    const char *method = lua_tolstring(L, -1, &method_len);
    if (!method || !str_case_equals_ascii(method, method_len, "GET")) {
        lua_pop(L, 2);
        return push_result(L, false, "skipped", 0);
    }
    lua_pop(L, 2); /* pop Method, HTTP */

    /* 3. Filter: Response.HTTPStatusCode == 200 or 206 */
    lua_getfield(L, 1, "Response");
    if (!lua_istable(L, -1)) {
        lua_pop(L, 1);
        return push_result(L, false, "skipped", 0);
    }
    lua_getfield(L, -1, "HTTPStatusCode");
    int status_is_num = 0;
    lua_Integer status_code = lua_tointegerx(L, -1, &status_is_num);
    if (!status_is_num || (status_code != 200 && status_code != 206)) {
        lua_pop(L, 2);
        return push_result(L, false, "skipped", 0);
    }
    lua_pop(L, 2); /* pop HTTPStatusCode, Response */

    /* 4. Extract Bucket info: Tenant, Id (or Marker) */
    lua_getfield(L, 1, "Bucket");
    if (!lua_istable(L, -1)) {
        lua_pop(L, 1);
        return push_result(L, false, "skipped", 0);
    }

    /* Tenant (optional) */
    lua_getfield(L, -1, "Tenant");
    size_t tenant_len = 0;
    const char *tenant = NULL;
    if (lua_isstring(L, -1)) {
        tenant = lua_tolstring(L, -1, &tenant_len);
    } else if (lua_isnil(L, -1)) {
        tenant = "";
        tenant_len = 0;
    } else {
        lua_pop(L, 2);
        return push_result(L, false, "skipped", 0);
    }

    /* Bucket Id (or Marker) */
    lua_getfield(L, -2, "Id");
    size_t bucket_len = 0;
    const char *bucket = NULL;
    if (lua_isstring(L, -1)) {
        bucket = lua_tolstring(L, -1, &bucket_len);
    }
    if (!bucket || bucket_len == 0) {
        lua_pop(L, 1); /* pop Id */
        lua_getfield(L, -2, "Marker");
        if (lua_isstring(L, -1)) {
            bucket = lua_tolstring(L, -1, &bucket_len);
        }
    }
    if (!bucket || bucket_len == 0) {
        lua_pop(L, 3); /* pop Marker/Id, Tenant, Bucket */
        return push_result(L, false, "skipped", 0);
    }

    /* 5. Extract Object info: Name, Instance */
    lua_getfield(L, 1, "Object");
    if (!lua_istable(L, -1)) {
        lua_pop(L, 3); /* pop Bucket subfields and Bucket */
        return push_result(L, false, "skipped", 0);
    }

    lua_getfield(L, -1, "Name");
    size_t object_key_len = 0;
    const char *object_key = lua_tolstring(L, -1, &object_key_len);
    if (!object_key || object_key_len == 0) {
        lua_pop(L, 5);
        return push_result(L, false, "skipped", 0);
    }

    lua_getfield(L, -2, "Instance");
    size_t instance_len = 0;
    const char *instance = NULL;
    if (lua_isstring(L, -1)) {
        instance = lua_tolstring(L, -1, &instance_len);
    } else if (lua_isnil(L, -1)) {
        instance = "";
        instance_len = 0;
    } else {
        lua_pop(L, 6);
        return push_result(L, false, "skipped", 0);
    }

    /* 6. Version Kind Resolution */
    char kind = 0;
    if (instance_len > 0 && !(instance_len == 4 && memcmp(instance, "null", 4) == 0)) {
        kind = 'v';
    } else if (instance_len == 0) {
        /* Check cfg.bucket_modes[bucket] */
        lua_getfield(L, 2, "bucket_modes");
        if (lua_istable(L, -1)) {
            lua_pushlstring(L, bucket, bucket_len);
            lua_gettable(L, -2);
            size_t mode_len = 0;
            const char *mode = lua_tolstring(L, -1, &mode_len);
            if (mode && mode_len == 11 && memcmp(mode, "unversioned", 11) == 0) {
                kind = 'u';
                instance = "";
                instance_len = 0;
            }
            lua_pop(L, 1); /* pop table lookup result */
        }
        lua_pop(L, 1); /* pop bucket_modes */
    }

    if (kind != 'u' && kind != 'v') {
        lua_pop(L, 6);
        return push_result(L, false, "skipped", 0);
    }

    /* 7. Read cfg settings */
    lua_getfield(L, 2, "socket_path");
    size_t socket_path_len = 0;
    const char *socket_path = lua_tolstring(L, -1, &socket_path_len);
    if (!socket_path || socket_path_len == 0 || socket_path[0] != '/') {
        lua_pop(L, 7);
        return push_result(L, false, "invalid_socket_path", 0);
    }

    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    if (socket_path_len >= sizeof(addr.sun_path)) {
        lua_pop(L, 7);
        return push_result(L, false, "socket_path_too_long", 0);
    }
    memcpy(addr.sun_path, socket_path, socket_path_len);
    addr.sun_path[socket_path_len] = '\0';
    lua_pop(L, 1); /* pop socket_path */

    lua_getfield(L, 2, "max_identity_bytes");
    size_t max_identity_bytes = RGW_TIERING_MAX_IDENTITY_BYTES;
    if (lua_isinteger(L, -1)) {
        lua_Integer max_id = lua_tointeger(L, -1);
        if (max_id > 0 && max_id <= RGW_TIERING_MAX_IDENTITY_BYTES) {
            max_identity_bytes = (size_t)max_id;
        }
    }
    lua_pop(L, 1); /* pop max_identity_bytes */

    /* 8. Encode canonical identity and format wire packet */
    access_identity_t ident;
    ident.tenant = tenant;
    ident.tenant_len = tenant_len;
    ident.bucket = bucket;
    ident.bucket_len = bucket_len;
    ident.object_key = object_key;
    ident.object_key_len = object_key_len;
    ident.kind = kind;
    ident.instance = instance;
    ident.instance_len = instance_len;

    uint8_t canonical_buf[RGW_TIERING_MAX_IDENTITY_BYTES];
    size_t canonical_len = 0;
    wire_status_t ws = encode_canonical_identity(
        &ident,
        max_identity_bytes,
        canonical_buf,
        sizeof(canonical_buf),
        &canonical_len
    );

    if (ws != WIRE_OK) {
        lua_pop(L, 6);
        return push_result(L, false, "encode_error", (int)ws);
    }

    uint8_t packet[RGW_TIERING_MAX_PACKET_SIZE];
    size_t packet_len = 0;
    ws = format_wire_packet(canonical_buf, canonical_len, packet, sizeof(packet), &packet_len);
    if (ws != WIRE_OK) {
        lua_pop(L, 6);
        return push_result(L, false, "format_error", (int)ws);
    }

    /* Pop remaining Lua stack items holding string pointers */
    lua_pop(L, 6);

    /* 9. Send datagram nonblocking over AF_UNIX */
    int fd = socket(AF_UNIX, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return push_result(L, false, "socket_error", errno);
    }

    ssize_t sent = sendto(fd, packet, packet_len, MSG_DONTWAIT,
                          (struct sockaddr *)&addr, sizeof(addr));
    int send_err = (sent < 0) ? errno : 0;
    close(fd);

    if (sent == (ssize_t)packet_len) {
        return push_result(L, true, "sent", 0);
    }

    return push_result(L, false, "send_error", send_err > 0 ? send_err : 0);
}

static const struct luaL_Reg sender_funcs[] = {
    {"record_access", l_record_access},
    {NULL, NULL}
};

RGW_TIERING_EXPORT int luaopen_rgw_tiering_sender(lua_State *L) {
    lua_newtable(L);
#if LUA_VERSION_NUM >= 502
    luaL_setfuncs(L, sender_funcs, 0);
#else
    luaL_register(L, NULL, sender_funcs);
#endif
    return 1;
}
