// SPDX-License-Identifier: LGPL-2.1-or-later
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

#define PLACEMENT_TARGET_NAME "intelligent-tiering"
#define PLACEMENT_TARGET_NAME_LEN 19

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

/* Operations that produce an access event (docs/PLANS/ingress/PLAN_v4.md §3). */
enum tracked_op {
    OP_NONE = 0,
    OP_GET_OBJ,            /* get_obj: GET 200/206 */
    OP_PUT_OBJ,            /* put_obj: PUT 200 without uploadId */
    OP_COPY_OBJ,           /* copy_obj: PUT 200, destination object */
    OP_COMPLETE_MULTIPART  /* complete_multipart: POST 200 */
};

static bool bytes_equal(const char *s, size_t len, const char *lit) {
    size_t lit_len = strlen(lit);
    return s && len == lit_len && memcmp(s, lit, lit_len) == 0;
}

static enum tracked_op classify_op(const char *rgw_op, size_t rgw_op_len) {
    if (bytes_equal(rgw_op, rgw_op_len, "get_obj")) return OP_GET_OBJ;
    if (bytes_equal(rgw_op, rgw_op_len, "put_obj")) return OP_PUT_OBJ;
    if (bytes_equal(rgw_op, rgw_op_len, "copy_obj")) return OP_COPY_OBJ;
    if (bytes_equal(rgw_op, rgw_op_len, "complete_multipart")) return OP_COMPLETE_MULTIPART;
    return OP_NONE;
}

static const char *expected_method(enum tracked_op op) {
    switch (op) {
    case OP_GET_OBJ: return "GET";
    case OP_PUT_OBJ: return "PUT";
    case OP_COPY_OBJ: return "PUT";
    case OP_COMPLETE_MULTIPART: return "POST";
    default: return NULL;
    }
}

/*
 * record_access(Request, cfg)
 *
 * Implements native in-memory access event filtering and datagram dispatch.
 * Filter sequence according to AGENTS_PLAN v3 (section 4.1):
 * 1. PLACEMENT TARGET GATE FIRST: Request.Bucket.PlacementRule.Name == "intelligent-tiering"
 *    If mismatch or missing, short-circuit immediately without reading HTTP or Object fields!
 * 2. Successful access operation filters (docs/PLANS/ingress/PLAN_v4.md §3):
 *    - get_obj: HTTP.Method == "GET", Response.HTTPStatusCode in {200, 206}
 *    - put_obj: HTTP.Method == "PUT", Response.HTTPStatusCode == 200, Request.HTTP.Parameters["uploadId"] is nil
 *    - copy_obj: HTTP.Method == "PUT", Response.HTTPStatusCode == 200 (destination object)
 *    - complete_multipart: HTTP.Method == "POST", Response.HTTPStatusCode == 200
 *    - everything else is skipped, including post_obj, delete_obj and multi_object_delete
 * 3. Extract and validate identity fields:
 *    - Tenant: string or nil -> ""
 *    - Bucket ID: Request.Bucket.Id (or fallback Marker)
 *    - Bucket Name: Request.Bucket.Name (required for auto-bootstrapping Bucket Control)
 *    - Object Name: Request.Object.Name (required, valid UTF-8, no NUL, no raw 0xFF)
 *    - Instance: Request.Object.Instance (required string)
 * 4. Universal null/version normalization (section 4.4):
 *    - Instance == "" or "null" -> kind 'u', instance = ""
 *    - Non-empty != "null" -> kind 'v', instance = raw instance
 * 5. Format AccessEventV1 packet and transmit via non-blocking AF_UNIX datagram socket.
 *
 * Return values to Lua:
 *   true,  "sent", 0
 *   false, "skipped", 0
 *   false, stable_error_code, positive_POSIX_errno_or_0
 */
static int l_record_access(lua_State *L) {
    if (lua_gettop(L) < 2) {
        return push_result(L, false, "invalid_arguments", 0);
    }
    if (!lua_istable(L, 1) || !lua_istable(L, 2)) {
        return push_result(L, false, "invalid_arguments", 0);
    }

    /*
     * 1. FIRST BUSINESS CHECK IN C (section 4.1):
     *    Request.Bucket.PlacementRule.Name == "intelligent-tiering"
     *    Inspect only Bucket and PlacementRule.Name. Never read HTTP, Response, or Object
     *    if this placement gate fails.
     */
    lua_getfield(L, 1, "Bucket");
    if (!lua_istable(L, -1)) {
        lua_pop(L, 1);
        return push_result(L, false, "skipped", 0);
    }

    lua_getfield(L, -1, "PlacementRule");
    if (!lua_istable(L, -1)) {
        lua_pop(L, 2); /* pop PlacementRule, Bucket */
        return push_result(L, false, "skipped", 0);
    }

    lua_getfield(L, -1, "Name");
    if (lua_type(L, -1) != LUA_TSTRING) {
        lua_pop(L, 3); /* pop Name, PlacementRule, Bucket */
        return push_result(L, false, "skipped", 0);
    }

    size_t rule_len = 0;
    const char *rule = lua_tolstring(L, -1, &rule_len);
    if (!rule || rule_len != PLACEMENT_TARGET_NAME_LEN ||
        memcmp(rule, PLACEMENT_TARGET_NAME, PLACEMENT_TARGET_NAME_LEN) != 0) {
        lua_pop(L, 3); /* pop Name, PlacementRule, Bucket */
        return push_result(L, false, "skipped", 0);
    }
    lua_pop(L, 2); /* pop Name, PlacementRule. Keep Bucket at stack index 3 */

    /*
     * 2. Filter successful access operations (docs/PLANS/ingress/PLAN_v4.md §3):
     *    get_obj            GET  200 or 206
     *    put_obj            PUT  200, Parameters["uploadId"] is nil (upload part otherwise)
     *    copy_obj           PUT  200 (Request.Object is the destination object)
     *    complete_multipart POST 200
     *    all other operations are skipped (HEAD, select, post_obj, deletes, multipart steps, ...)
     */
    lua_getfield(L, 1, "RGWOp");
    if (lua_type(L, -1) != LUA_TSTRING) {
        lua_pop(L, 2); /* pop RGWOp, Bucket */
        return push_result(L, false, "skipped", 0);
    }
    size_t rgw_op_len = 0;
    const char *rgw_op = lua_tolstring(L, -1, &rgw_op_len);
    enum tracked_op op = classify_op(rgw_op, rgw_op_len);
    lua_pop(L, 1); /* pop RGWOp */
    if (op == OP_NONE) {
        lua_pop(L, 1); /* pop Bucket */
        return push_result(L, false, "skipped", 0);
    }

    /* HTTP.Method */
    lua_getfield(L, 1, "HTTP");
    if (!lua_istable(L, -1)) {
        lua_pop(L, 2); /* pop HTTP, Bucket */
        return push_result(L, false, "skipped", 0);
    }
    lua_getfield(L, -1, "Method");
    if (lua_type(L, -1) != LUA_TSTRING) {
        lua_pop(L, 3); /* pop Method, HTTP, Bucket */
        return push_result(L, false, "skipped", 0);
    }
    size_t method_len = 0;
    const char *method = lua_tolstring(L, -1, &method_len);
    if (!method || !str_case_equals_ascii(method, method_len, expected_method(op))) {
        lua_pop(L, 3); /* pop Method, HTTP, Bucket */
        return push_result(L, false, "skipped", 0);
    }
    if (op == OP_PUT_OBJ) {
        /* Upload part and upload part copy carry an uploadId query parameter -> skip (A14) */
        lua_getfield(L, -2, "Parameters");
        if (lua_istable(L, -1)) {
            lua_getfield(L, -1, "uploadId");
            if (!lua_isnil(L, -1)) {
                lua_pop(L, 5); /* pop uploadId, Parameters, Method, HTTP, Bucket */
                return push_result(L, false, "skipped", 0);
            }
            lua_pop(L, 1); /* pop uploadId */
        }
        lua_pop(L, 1); /* pop Parameters */
    }
    lua_pop(L, 2); /* pop Method, HTTP */

    /* Response.HTTPStatusCode (Response.RGWCode is not read: it cannot detect late copy failures, A10) */
    lua_getfield(L, 1, "Response");
    if (!lua_istable(L, -1)) {
        lua_pop(L, 2); /* pop Response, Bucket */
        return push_result(L, false, "skipped", 0);
    }
    lua_getfield(L, -1, "HTTPStatusCode");
    int status_is_num = 0;
    lua_Integer status_code = lua_tointegerx(L, -1, &status_is_num);
    bool status_ok = status_is_num &&
        (status_code == 200 || (op == OP_GET_OBJ && status_code == 206));
    if (!status_ok) {
        lua_pop(L, 3); /* pop HTTPStatusCode, Response, Bucket */
        return push_result(L, false, "skipped", 0);
    }
    lua_pop(L, 2); /* pop HTTPStatusCode, Response */

    /*
     * 3. Extract Bucket fields:
     *    Bucket table is currently at stack top (index 3).
     */
    /* Tenant (optional string; nil maps to empty "") */
    lua_getfield(L, 3, "Tenant");
    size_t tenant_len = 0;
    const char *tenant = NULL;
    if (lua_type(L, -1) == LUA_TSTRING) {
        tenant = lua_tolstring(L, -1, &tenant_len);
    } else if (lua_isnil(L, -1)) {
        tenant = "";
        tenant_len = 0;
    } else {
        lua_pop(L, 2); /* pop Tenant, Bucket */
        return push_result(L, false, "skipped", 0);
    }

    /* Bucket Id (fallback Marker if Id is nil or empty) */
    lua_getfield(L, 3, "Id");
    size_t bucket_len = 0;
    const char *bucket = NULL;
    if (lua_type(L, -1) == LUA_TSTRING) {
        bucket = lua_tolstring(L, -1, &bucket_len);
    }
    if (!bucket || bucket_len == 0) {
        lua_pop(L, 1); /* pop Id */
        lua_getfield(L, 3, "Marker");
        if (lua_type(L, -1) == LUA_TSTRING) {
            bucket = lua_tolstring(L, -1, &bucket_len);
        }
    }
    if (!bucket || bucket_len == 0) {
        lua_pop(L, 3); /* pop Marker/Id, Tenant, Bucket */
        return push_result(L, false, "skipped", 0);
    }

    /* Bucket Name (required for automatic Bucket Control bootstrap) */
    lua_getfield(L, 3, "Name");
    size_t bucket_name_len = 0;
    const char *bucket_name = NULL;
    if (lua_type(L, -1) == LUA_TSTRING) {
        bucket_name = lua_tolstring(L, -1, &bucket_name_len);
    }
    if (!bucket_name || bucket_name_len == 0) {
        lua_pop(L, 4); /* pop Name, Id/Marker, Tenant, Bucket */
        return push_result(L, false, "skipped", 0);
    }

    /*
     * 4. Extract Object fields: Name, Instance
     */
    lua_getfield(L, 1, "Object");
    if (!lua_istable(L, -1)) {
        lua_pop(L, 5);
        return push_result(L, false, "skipped", 0);
    }

    lua_getfield(L, -1, "Name");
    if (lua_type(L, -1) != LUA_TSTRING) {
        lua_pop(L, 7);
        return push_result(L, false, "skipped", 0);
    }
    size_t object_key_len = 0;
    const char *object_key = lua_tolstring(L, -1, &object_key_len);
    if (!object_key || object_key_len == 0) {
        lua_pop(L, 7);
        return push_result(L, false, "skipped", 0);
    }

    lua_getfield(L, -2, "Instance");
    if (lua_type(L, -1) != LUA_TSTRING) {
        lua_pop(L, 8);
        return push_result(L, false, "skipped", 0);
    }
    size_t instance_len = 0;
    const char *instance = lua_tolstring(L, -1, &instance_len);
    if (!instance) {
        lua_pop(L, 8);
        return push_result(L, false, "skipped", 0);
    }

    /*
     * 5. Version normalization (section 4.4):
     *    - "" or literal "null" -> kind 'u', normalized instance = ""
     *    - Non-empty != "null" -> kind 'v', normalized instance = raw instance
     */
    char kind = 0;
    if (instance_len == 0 || (instance_len == 4 && memcmp(instance, "null", 4) == 0)) {
        kind = 'u';
        instance = "";
        instance_len = 0;
    } else {
        kind = 'v';
    }

    /*
     * 6. Sender configuration from cfg (table at stack index 2)
     */
    lua_getfield(L, 2, "socket_path");
    if (lua_type(L, -1) != LUA_TSTRING) {
        lua_pop(L, 9);
        return push_result(L, false, "invalid_socket_path", 0);
    }
    size_t socket_path_len = 0;
    const char *socket_path = lua_tolstring(L, -1, &socket_path_len);
    if (!socket_path || socket_path_len == 0 || socket_path[0] != '/') {
        lua_pop(L, 9);
        return push_result(L, false, "invalid_socket_path", 0);
    }

    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    if (socket_path_len >= sizeof(addr.sun_path)) {
        lua_pop(L, 9);
        return push_result(L, false, "socket_path_too_long", 0);
    }
    memcpy(addr.sun_path, socket_path, socket_path_len);
    addr.sun_path[socket_path_len] = '\0';
    lua_pop(L, 1); /* pop socket_path */

    lua_getfield(L, 2, "max_identity_bytes");
    size_t max_identity_bytes = RGW_TIERING_MAX_IDENTITY_BYTES;
    if (lua_type(L, -1) == LUA_TNUMBER && lua_isinteger(L, -1)) {
        lua_Integer max_id = lua_tointeger(L, -1);
        if (max_id > 0 && max_id <= RGW_TIERING_MAX_IDENTITY_BYTES) {
            max_identity_bytes = (size_t)max_id;
        }
    }
    lua_pop(L, 1); /* pop max_identity_bytes */

    /*
     * 7. Serialize canonical identity and format wire packet v2
     */
    access_identity_t ident;
    ident.tenant = tenant;
    ident.tenant_len = tenant_len;
    ident.bucket = bucket;
    ident.bucket_len = bucket_len;
    ident.bucket_name = bucket_name;
    ident.bucket_name_len = bucket_name_len;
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
        lua_pop(L, 8);
        return push_result(L, false, "encode_error", (int)ws);
    }

    uint8_t packet[RGW_TIERING_MAX_PACKET_SIZE];
    size_t packet_len = 0;
    ws = format_wire_packet(canonical_buf, canonical_len, packet, sizeof(packet), &packet_len);
    if (ws != WIRE_OK) {
        lua_pop(L, 8);
        return push_result(L, false, "format_error", (int)ws);
    }

    /* Release Lua string reference pointers on stack before performing socket I/O */
    lua_pop(L, 8);

    /*
     * 8. Dispatch datagram non-blocking over AF_UNIX socket (section 4.5):
     *    Open socket, issue sendto with MSG_DONTWAIT, and close immediately on all paths.
     */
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
