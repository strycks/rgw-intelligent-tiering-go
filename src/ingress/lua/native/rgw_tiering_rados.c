/*
 * rgw_tiering_rados.c — Native librados Lua C module for CAS access counter and schedule updates.
 *
 * This module provides high-efficiency atomic counter increments and schedule indexing
 * directly through librados C API, avoiding external process forks, shell quoting, and blind RMW races.
 */

#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <errno.h>
#include <time.h>

#include <lua.h>
#include <lauxlib.h>
#include <lualib.h>
#include <rados/librados.h>

#include "counter_codec.h"

#define RGW_TIERING_RADOS_METATABLE "rgw_tiering_rados.client"

#if defined(__GNUC__) && __GNUC__ >= 4
#define RGW_TIERING_EXPORT __attribute__((visibility("default")))
#else
#define RGW_TIERING_EXPORT
#endif

/* Userdata holding client resources and runtime configuration for a single request */
typedef struct {
    rados_t cluster;
    rados_ioctx_t counter_ioctx;
    rados_ioctx_t schedule_ioctx;
    int counter_ioctx_open;
    int schedule_ioctx_open;
    int closed;
    char schedule_pool[256];
    char namespace_name[256];
    uint64_t max_identity_bytes;
    uint64_t max_b64_key_bytes;
    uint64_t backoff_base_us;
    uint64_t backoff_max_us;
} rgw_tiering_client_t;

/* Internal PRNG state for per-request conflict backoff jitter */
static uint64_t xorshift64(uint64_t *state) {
    uint64_t x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    return x;
}

/* Performs capped exponential backoff sleep with full random jitter between CAS conflicts */
static void do_backoff(uint64_t base_us, uint64_t max_us, uint64_t conflicts, uint64_t *rng_state) {
    uint64_t cap = base_us;
    if (conflicts > 1) {
        if (conflicts - 1 >= 63) {
            cap = max_us;
        } else {
            uint64_t multiplier = 1ULL << (conflicts - 1);
            if (base_us > UINT64_MAX / multiplier) {
                cap = max_us;
            } else {
                cap = base_us * multiplier;
                if (cap > max_us) {
                    cap = max_us;
                }
            }
        }
    }
    if (cap > max_us) {
        cap = max_us;
    }

    uint64_t sleep_us = 0;
    if (cap > 0) {
        sleep_us = xorshift64(rng_state) % (cap + 1ULL);
    }

    if (sleep_us > 0) {
        struct timespec req;
        req.tv_sec = (time_t)(sleep_us / 1000000ULL);
        req.tv_nsec = (long)((sleep_us % 1000000ULL) * 1000ULL);
        while (nanosleep(&req, &req) == -1 && errno == EINTR) {
            /* Retry sleep until budget is completely consumed */
        }
    }
}

/* Unwinds partial librados resources in reverse order upon initialization or closure */
static void destroy_client_resources(rgw_tiering_client_t *c) {
    if (c->closed) {
        return;
    }
    if (c->schedule_ioctx_open) {
        rados_ioctx_destroy(c->schedule_ioctx);
        c->schedule_ioctx_open = 0;
    }
    if (c->counter_ioctx_open) {
        rados_ioctx_destroy(c->counter_ioctx);
        c->counter_ioctx_open = 0;
    }
    if (c->cluster != NULL) {
        rados_shutdown(c->cluster);
        c->cluster = NULL;
    }
    c->closed = 1;
}

/* Helper to validate and extract string fields from the Lua config table */
static const char *get_table_string(lua_State *L, int table_idx, const char *key, size_t *out_len) {
    lua_getfield(L, table_idx, key);
    if (!lua_isstring(L, -1)) {
        lua_pop(L, 1);
        return NULL;
    }
    const char *str = lua_tolstring(L, -1, out_len);
    lua_pop(L, 1);
    if (str != NULL && *out_len > 0 && memchr(str, '\0', *out_len) != NULL) {
        return NULL; /* Reject embedded NUL characters */
    }
    return str;
}

/* Helper to validate and extract positive numbers from the Lua config table */
static int get_table_int64(lua_State *L, int table_idx, const char *key, int64_t *out_val) {
    lua_getfield(L, table_idx, key);
    if (!lua_isnumber(L, -1)) {
        lua_pop(L, 1);
        return -1;
    }
    lua_Integer val = lua_tointeger(L, -1);
    lua_pop(L, 1);
    if (val < 0) {
        return -1;
    }
    *out_val = (int64_t)val;
    return 0;
}

/*
 * native.open(options_table)
 *
 * Initializes a new librados cluster handle and opens the counter ioctx.
 * The schedule ioctx is opened lazily upon the first upsert_schedule call.
 * Unwinds all allocated resources in reverse order if any configuration or connection step fails.
 */
static int rgw_tiering_open(lua_State *L) {
    if (!lua_istable(L, 1)) {
        lua_pushnil(L);
        lua_pushstring(L, "config_invalid");
        lua_pushinteger(L, 0);
        return 3;
    }

    size_t cluster_len = 0, conf_len = 0, client_len = 0, keyring_len = 0;
    size_t counter_pool_len = 0, schedule_pool_len = 0, ns_len = 0;

    const char *cluster_name = get_table_string(L, 1, "cluster", &cluster_len);
    const char *conf_path = get_table_string(L, 1, "conf_path", &conf_len);
    const char *client_name = get_table_string(L, 1, "client_name", &client_len);
    const char *keyring_path = get_table_string(L, 1, "keyring_path", &keyring_len);
    const char *counter_pool = get_table_string(L, 1, "counter_pool", &counter_pool_len);
    const char *schedule_pool = get_table_string(L, 1, "schedule_pool", &schedule_pool_len);
    const char *namespace_str = get_table_string(L, 1, "namespace", &ns_len);

    int64_t osd_timeout = 0, mon_timeout = 0, backoff_base = 0, backoff_max = 0, max_identity = 0;

    if (!cluster_name || cluster_len == 0 ||
        !conf_path || conf_len == 0 || conf_path[0] != '/' ||
        !client_name || client_len == 0 ||
        !keyring_path || keyring_len == 0 || keyring_path[0] != '/' ||
        !counter_pool || counter_pool_len == 0 || counter_pool_len >= 256 ||
        !schedule_pool || schedule_pool_len == 0 || schedule_pool_len >= 256 ||
        !namespace_str || ns_len >= 256 ||
        get_table_int64(L, 1, "osd_op_timeout_seconds", &osd_timeout) != 0 || osd_timeout <= 0 ||
        get_table_int64(L, 1, "mon_op_timeout_seconds", &mon_timeout) != 0 || mon_timeout <= 0 ||
        get_table_int64(L, 1, "backoff_base_us", &backoff_base) != 0 || backoff_base < 0 ||
        get_table_int64(L, 1, "backoff_max_us", &backoff_max) != 0 || backoff_max < backoff_base ||
        get_table_int64(L, 1, "max_identity_bytes", &max_identity) != 0 || max_identity <= 0) {
        lua_pushnil(L);
        lua_pushstring(L, "config_invalid");
        lua_pushinteger(L, 0);
        return 3;
    }

    /* Reject unresolved operator placeholders before attempting native init */
    if (strcmp(client_name, "CHANGE-ME") == 0 || strcmp(keyring_path, "CHANGE-ME") == 0) {
        lua_pushnil(L);
        lua_pushstring(L, "config_invalid");
        lua_pushinteger(L, 0);
        return 3;
    }

    /* Compute safe Base64url upper bound: ceil(4 * N / 3) with overflow guard */
    uint64_t max_id = (uint64_t)max_identity;
    if (max_id > (UINT64_MAX - 2ULL) / 4ULL) {
        lua_pushnil(L);
        lua_pushstring(L, "config_invalid");
        lua_pushinteger(L, 0);
        return 3;
    }
    uint64_t max_b64 = (max_id * 4ULL + 2ULL) / 3ULL;

    /* Allocate userdata and set its protected metatable */
    rgw_tiering_client_t *c = (rgw_tiering_client_t *)lua_newuserdata(L, sizeof(rgw_tiering_client_t));
    memset(c, 0, sizeof(*c));
    c->closed = 0;
    luaL_setmetatable(L, RGW_TIERING_RADOS_METATABLE);

    memcpy(c->schedule_pool, schedule_pool, schedule_pool_len);
    c->schedule_pool[schedule_pool_len] = '\0';
    memcpy(c->namespace_name, namespace_str, ns_len);
    c->namespace_name[ns_len] = '\0';
    c->max_identity_bytes = max_id;
    c->max_b64_key_bytes = max_b64;
    c->backoff_base_us = (uint64_t)backoff_base;
    c->backoff_max_us = (uint64_t)backoff_max;

    /* 1. Create cluster handle with full client identity */
    int rc = rados_create2(&c->cluster, cluster_name, client_name, 0);
    if (rc < 0) {
        destroy_client_resources(c);
        lua_pushnil(L);
        lua_pushstring(L, "connect_failed");
        lua_pushinteger(L, rc);
        return 3;
    }

    /* 2. Read configuration file */
    rc = rados_conf_read_file(c->cluster, conf_path);
    if (rc < 0) {
        destroy_client_resources(c);
        lua_pushnil(L);
        lua_pushstring(L, "connect_failed");
        lua_pushinteger(L, rc);
        return 3;
    }

    /* 3. Set dedicated CephX keyring */
    rc = rados_conf_set(c->cluster, "keyring", keyring_path);
    if (rc < 0) {
        destroy_client_resources(c);
        lua_pushnil(L);
        lua_pushstring(L, "connect_failed");
        lua_pushinteger(L, rc);
        return 3;
    }

    /* 4. Set operation timeouts before connecting */
    char timeout_buf[32];
    snprintf(timeout_buf, sizeof(timeout_buf), "%ld", (long)osd_timeout);
    rados_conf_set(c->cluster, "rados_osd_op_timeout", timeout_buf);
    snprintf(timeout_buf, sizeof(timeout_buf), "%ld", (long)mon_timeout);
    rados_conf_set(c->cluster, "rados_mon_op_timeout", timeout_buf);

    /* 5. Connect to RADOS cluster */
    rc = rados_connect(c->cluster);
    if (rc < 0) {
        destroy_client_resources(c);
        lua_pushnil(L);
        lua_pushstring(L, "connect_failed");
        lua_pushinteger(L, rc);
        return 3;
    }

    /* 6. Open counter ioctx and configure namespace */
    rc = rados_ioctx_create(c->cluster, counter_pool, &c->counter_ioctx);
    if (rc < 0) {
        destroy_client_resources(c);
        lua_pushnil(L);
        lua_pushstring(L, "ioctx_failed");
        lua_pushinteger(L, rc);
        return 3;
    }
    c->counter_ioctx_open = 1;
    rados_ioctx_set_namespace(c->counter_ioctx, c->namespace_name);

    /* Return initialized client userdata on stack */
    return 1;
}

/*
 * client:atomic_increment(counter_oid, omap_key, cas_retry_limit)
 *
 * Executes atomic read-compare-and-set loop directly against librados OMAP.
 * Handles missing counter shard and missing OMAP key by building a candidate
 * with expected empty buffer and next value "1".
 * A compound write combines idempotent create + omap_cmp + omap_set on the shard object.
 * Only -ECANCELED (compare failure) triggers bounded backoff and retry.
 */
static int client_atomic_increment(lua_State *L) {
    rgw_tiering_client_t *c = (rgw_tiering_client_t *)luaL_checkudata(L, 1, RGW_TIERING_RADOS_METATABLE);
    if (c->closed) {
        lua_pushnil(L);
        lua_pushstring(L, "module_closed");
        lua_pushinteger(L, 0);
        return 3;
    }

    size_t oid_len = 0;
    const char *counter_oid = luaL_checklstring(L, 2, &oid_len);
    size_t key_len = 0;
    const char *omap_key = luaL_checklstring(L, 3, &key_len);
    lua_Integer retry_limit_val = luaL_checkinteger(L, 4);

    if (oid_len == 0 || oid_len >= 256 || memchr(counter_oid, '\0', oid_len) != NULL) {
        lua_pushnil(L);
        lua_pushstring(L, "config_invalid");
        lua_pushinteger(L, 0);
        return 3;
    }
    if (key_len == 0 || key_len > c->max_b64_key_bytes || memchr(omap_key, '\0', key_len) != NULL) {
        lua_pushnil(L);
        lua_pushstring(L, "config_invalid");
        lua_pushinteger(L, 0);
        return 3;
    }
    if (retry_limit_val < 0) {
        lua_pushnil(L);
        lua_pushstring(L, "config_invalid");
        lua_pushinteger(L, 0);
        return 3;
    }
    uint64_t cas_retry_limit = (uint64_t)retry_limit_val;

    /* Initialize PRNG state seeded from monotonic clock and local stack address */
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    uint64_t rng_state = (uint64_t)now.tv_sec ^ ((uint64_t)now.tv_nsec << 16) ^ (uintptr_t)&now;
    if (rng_state == 0) {
        rng_state = 0xdeadbeefcafebabeULL;
    }

    uint64_t conflicts = 0;

    while (1) {
        /* Read single key via compound read op */
        rados_read_op_t read_op = rados_create_read_op();
        rados_omap_iter_t iter = NULL;
        int rval = -99999;
        const char *read_keys[] = { omap_key };
        const size_t read_key_lens[] = { key_len };
        rados_read_op_omap_get_vals_by_keys2(read_op, read_keys, 1, read_key_lens, &iter, &rval);
        int op_rc = rados_read_op_operate(read_op, c->counter_ioctx, counter_oid, 0);
        rados_release_read_op(read_op);

        char expected_buf[COUNTER_CODEC_BUFFER_SIZE];
        size_t expected_len = 0;
        char next_buf[COUNTER_CODEC_BUFFER_SIZE];
        size_t next_len = 0;

        if (op_rc == -ENOENT) {
            /* Counter shard object does not exist yet: candidate expects absent key */
            if (iter != NULL) {
                rados_omap_get_end(iter);
            }
            expected_len = 0;
            counter_codec_absent(next_buf, sizeof(next_buf), &next_len);
        } else if (op_rc < 0) {
            if (iter != NULL) {
                rados_omap_get_end(iter);
            }
            lua_pushnil(L);
            lua_pushstring(L, "read_failed");
            lua_pushinteger(L, op_rc);
            return 3;
        } else {
            if (rval < 0) {
                if (iter != NULL) {
                    rados_omap_get_end(iter);
                }
                lua_pushnil(L);
                lua_pushstring(L, "read_failed");
                lua_pushinteger(L, rval);
                return 3;
            }

            char *out_key = NULL;
            char *out_val = NULL;
            size_t out_key_len = 0;
            size_t out_val_len = 0;
            int has_entry = 0;
            int duplicate_or_unexpected = 0;

            while (1) {
                int next_rc = rados_omap_get_next2(iter, &out_key, &out_val, &out_key_len, &out_val_len);
                if (next_rc < 0) {
                    rados_omap_get_end(iter);
                    lua_pushnil(L);
                    lua_pushstring(L, "read_failed");
                    lua_pushinteger(L, next_rc);
                    return 3;
                }
                if (out_key == NULL) {
                    break; /* End of iterator */
                }
                if (has_entry) {
                    duplicate_or_unexpected = 1;
                } else {
                    has_entry = 1;
                    if (out_key_len != key_len || memcmp(out_key, omap_key, key_len) != 0) {
                        duplicate_or_unexpected = 1;
                    } else if (out_val_len == 0) {
                        /* Present empty value violates counter format contract */
                        rados_omap_get_end(iter);
                        lua_pushnil(L);
                        lua_pushstring(L, "counter_invalid");
                        lua_pushinteger(L, 0);
                        return 3;
                    } else {
                        int codec_rc = counter_codec_parse_and_increment(
                            out_val, out_val_len, next_buf, sizeof(next_buf), &next_len);
                        if (codec_rc == COUNTER_CODEC_OVERFLOW) {
                            rados_omap_get_end(iter);
                            lua_pushnil(L);
                            lua_pushstring(L, "counter_overflow");
                            lua_pushinteger(L, 0);
                            return 3;
                        } else if (codec_rc != COUNTER_CODEC_OK) {
                            rados_omap_get_end(iter);
                            lua_pushnil(L);
                            lua_pushstring(L, "counter_invalid");
                            lua_pushinteger(L, 0);
                            return 3;
                        }

                        if (out_val_len >= sizeof(expected_buf)) {
                            rados_omap_get_end(iter);
                            lua_pushnil(L);
                            lua_pushstring(L, "counter_invalid");
                            lua_pushinteger(L, 0);
                            return 3;
                        }
                        memcpy(expected_buf, out_val, out_val_len);
                        expected_len = out_val_len;
                    }
                }
            }
            rados_omap_get_end(iter);

            if (duplicate_or_unexpected) {
                lua_pushnil(L);
                lua_pushstring(L, "read_failed");
                lua_pushinteger(L, 0);
                return 3;
            }

            if (!has_entry) {
                /* Key absent in existing shard object: candidate expects absent key */
                expected_len = 0;
                counter_codec_absent(next_buf, sizeof(next_buf), &next_len);
            }
        }

        /* Build compound write op: idempotent create -> omap_cmp -> omap_set */
        rados_write_op_t write_op = rados_create_write_op();
        /*
         * LIBRADOS_CREATE_IDEMPOTENT ensures the shard object exists without truncating
         * or resetting existing OMAP keys if the object was already created.
         */
        rados_write_op_create(write_op, LIBRADOS_CREATE_IDEMPOTENT, NULL);

        int compare_rc = -99999;
        rados_write_op_omap_cmp2(write_op, omap_key, LIBRADOS_CMPXATTR_OP_EQ,
                                 expected_len > 0 ? expected_buf : "",
                                 key_len, expected_len, &compare_rc);

        const char *set_keys[] = { omap_key };
        const char *set_vals[] = { next_buf };
        const size_t set_key_lens[] = { key_len };
        const size_t set_val_lens[] = { next_len };
        rados_write_op_omap_set2(write_op, set_keys, set_vals, set_key_lens, set_val_lens, 1);

        int write_rc = rados_write_op_operate(write_op, c->counter_ioctx, counter_oid, NULL, 0);
        rados_release_write_op(write_op);

        /* Compare success and operation success commit the increment atomically */
        if (write_rc == 0 && compare_rc == 0) {
            lua_pushlstring(L, next_buf, next_len);
            return 1;
        }

        /*
         * Librados returns -ECANCELED when an omap_cmp suboperation fails.
         * Only this compare mismatch indicates a concurrent CAS conflict that can be retried.
         */
        if (write_rc == -ECANCELED || compare_rc == -ECANCELED) {
            if (conflicts >= cas_retry_limit) {
                lua_pushnil(L);
                lua_pushstring(L, "conflict_exhausted");
                lua_pushinteger(L, -ECANCELED);
                return 3;
            }
            conflicts++;
            do_backoff(c->backoff_base_us, c->backoff_max_us, conflicts, &rng_state);
            continue;
        }

        /*
         * Timed out write operations may have successfully committed on the OSD.
         * Retrying could double count, so return counter_unknown and do not retry.
         */
        if (write_rc == -ETIMEDOUT) {
            lua_pushnil(L);
            lua_pushstring(L, "counter_unknown");
            lua_pushinteger(L, write_rc);
            return 3;
        }

        /* Unrecoverable error (e.g., EPERM, EIO, pool error) */
        lua_pushnil(L);
        lua_pushstring(L, "counter_failed");
        lua_pushinteger(L, write_rc);
        return 3;
    }
}

/*
 * client:upsert_schedule(schedule_oid, omap_key)
 *
 * Lazily opens the schedule ioctx under the configured namespace on first call,
 * then idempotently sets the identity key with exact single ASCII byte "1" (0x31).
 * OMAP set automatically creates the daily schedule object if missing.
 */
static int client_upsert_schedule(lua_State *L) {
    rgw_tiering_client_t *c = (rgw_tiering_client_t *)luaL_checkudata(L, 1, RGW_TIERING_RADOS_METATABLE);
    if (c->closed) {
        lua_pushnil(L);
        lua_pushstring(L, "module_closed");
        lua_pushinteger(L, 0);
        return 3;
    }

    size_t oid_len = 0;
    const char *schedule_oid = luaL_checklstring(L, 2, &oid_len);
    size_t key_len = 0;
    const char *omap_key = luaL_checklstring(L, 3, &key_len);

    if (oid_len == 0 || oid_len >= 256 || memchr(schedule_oid, '\0', oid_len) != NULL) {
        lua_pushnil(L);
        lua_pushstring(L, "config_invalid");
        lua_pushinteger(L, 0);
        return 3;
    }
    if (key_len == 0 || key_len > c->max_b64_key_bytes || memchr(omap_key, '\0', key_len) != NULL) {
        lua_pushnil(L);
        lua_pushstring(L, "config_invalid");
        lua_pushinteger(L, 0);
        return 3;
    }

    /* Lazily open schedule ioctx after counter CAS success */
    if (!c->schedule_ioctx_open) {
        int rc = rados_ioctx_create(c->cluster, c->schedule_pool, &c->schedule_ioctx);
        if (rc < 0) {
            lua_pushnil(L);
            lua_pushstring(L, "schedule_failed");
            lua_pushinteger(L, rc);
            return 3;
        }
        rados_ioctx_set_namespace(c->schedule_ioctx, c->namespace_name);
        c->schedule_ioctx_open = 1;
    }

    /* Set exactly one ASCII byte '1' (0x31) as pending schedule marker */
    rados_write_op_t write_op = rados_create_write_op();
    const char *set_keys[] = { omap_key };
    const char *set_vals[] = { "1" };
    const size_t set_key_lens[] = { key_len };
    const size_t set_val_lens[] = { 1 };
    rados_write_op_omap_set2(write_op, set_keys, set_vals, set_key_lens, set_val_lens, 1);

    int write_rc = rados_write_op_operate(write_op, c->schedule_ioctx, schedule_oid, NULL, 0);
    rados_release_write_op(write_op);

    if (write_rc == 0) {
        lua_pushboolean(L, 1);
        return 1;
    }

    if (write_rc == -ETIMEDOUT) {
        lua_pushnil(L);
        lua_pushstring(L, "schedule_unknown");
        lua_pushinteger(L, write_rc);
        return 3;
    }

    lua_pushnil(L);
    lua_pushstring(L, "schedule_failed");
    lua_pushinteger(L, write_rc);
    return 3;
}

/*
 * client:close()
 *
 * Explicitly releases schedule ioctx, counter ioctx, and cluster handle.
 * Safe to call multiple times (idempotent).
 */
static int client_close(lua_State *L) {
    rgw_tiering_client_t *c = (rgw_tiering_client_t *)luaL_checkudata(L, 1, RGW_TIERING_RADOS_METATABLE);
    destroy_client_resources(c);
    lua_pushboolean(L, 1);
    return 1;
}

/* Userdata garbage collection fallback */
static int client_gc(lua_State *L) {
    rgw_tiering_client_t *c = (rgw_tiering_client_t *)luaL_checkudata(L, 1, RGW_TIERING_RADOS_METATABLE);
    destroy_client_resources(c);
    return 0;
}

/* Module entry point */
RGW_TIERING_EXPORT int luaopen_rgw_tiering_rados(lua_State *L) {
    /* Create private metatable for client userdata */
    if (luaL_newmetatable(L, RGW_TIERING_RADOS_METATABLE)) {
        lua_newtable(L);
        lua_pushcfunction(L, client_atomic_increment);
        lua_setfield(L, -2, "atomic_increment");
        lua_pushcfunction(L, client_upsert_schedule);
        lua_setfield(L, -2, "upsert_schedule");
        lua_pushcfunction(L, client_close);
        lua_setfield(L, -2, "close");
        lua_setfield(L, -2, "__index");

        lua_pushcfunction(L, client_gc);
        lua_setfield(L, -2, "__gc");

        /* Prevent script from tampering with userdata metatable */
        lua_pushstring(L, "protected");
        lua_setfield(L, -2, "__metatable");
    }
    lua_pop(L, 1);

    /* Export module table containing the open function */
    lua_newtable(L);
    lua_pushcfunction(L, rgw_tiering_open);
    lua_setfield(L, -2, "open");
    return 1;
}
