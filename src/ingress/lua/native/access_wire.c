// SPDX-License-Identifier: LGPL-2.1-or-later
#define _POSIX_C_SOURCE 200809L

#include "access_wire.h"
#include <string.h>

static void write_u32be(uint8_t *buf, uint32_t val) {
    buf[0] = (uint8_t)((val >> 24) & 0xff);
    buf[1] = (uint8_t)((val >> 16) & 0xff);
    buf[2] = (uint8_t)((val >> 8) & 0xff);
    buf[3] = (uint8_t)(val & 0xff);
}

static uint32_t read_u32be(const uint8_t *buf) {
    return ((uint32_t)buf[0] << 24) |
           ((uint32_t)buf[1] << 16) |
           ((uint32_t)buf[2] << 8) |
           ((uint32_t)buf[3]);
}

static bool has_embedded_nul(const char *str, size_t len) {
    if (!str || len == 0) return false;
    for (size_t i = 0; i < len; ++i) {
        if (str[i] == '\0') {
            return true;
        }
    }
    return false;
}

static bool has_raw_ff(const char *str, size_t len) {
    if (!str || len == 0) return false;
    const uint8_t *p = (const uint8_t *)str;
    for (size_t i = 0; i < len; ++i) {
        if (p[i] == RGW_TIERING_STORAGE_KEY_DELIMITER) {
            return true;
        }
    }
    return false;
}

/*
 * is_valid_utf8 validates that data complies with RFC 3629 UTF-8 encoding rules.
 * It strictly rejects:
 * - Overlong byte sequences (e.g. 2-byte NUL or ASCII representations).
 * - UTF-16 surrogate halves (0xD800..0xDFFF).
 * - Code points beyond Unicode maximum (U+10FFFF).
 */
bool is_valid_utf8(const uint8_t *data, size_t len) {
    if (!data && len > 0) return false;
    size_t i = 0;
    while (i < len) {
        uint8_t b0 = data[i];
        if (b0 <= 0x7F) {
            /* 1 byte: 0x00..0x7F */
            i++;
        } else if (b0 >= 0xC2 && b0 <= 0xDF) {
            /* 2 bytes: 0xC2..0xDF 0x80..0xBF */
            if (i + 1 >= len) return false;
            uint8_t b1 = data[i + 1];
            if ((b1 & 0xC0) != 0x80) return false;
            i += 2;
        } else if (b0 == 0xE0) {
            /* 3 bytes: 0xE0 0xA0..0xBF 0x80..0xBF (disallowing overlong sequences) */
            if (i + 2 >= len) return false;
            uint8_t b1 = data[i + 1];
            uint8_t b2 = data[i + 2];
            if (b1 < 0xA0 || b1 > 0xBF || (b2 & 0xC0) != 0x80) return false;
            i += 3;
        } else if (b0 >= 0xE1 && b0 <= 0xEC) {
            /* 3 bytes: 0xE1..0xEC 0x80..0xBF 0x80..0xBF */
            if (i + 2 >= len) return false;
            uint8_t b1 = data[i + 1];
            uint8_t b2 = data[i + 2];
            if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80) return false;
            i += 3;
        } else if (b0 == 0xED) {
            /* 3 bytes: 0xED 0x80..0x9F 0x80..0xBF (disallowing surrogates 0xD800..0xDFFF) */
            if (i + 2 >= len) return false;
            uint8_t b1 = data[i + 1];
            uint8_t b2 = data[i + 2];
            if (b1 < 0x80 || b1 > 0x9F || (b2 & 0xC0) != 0x80) return false;
            i += 3;
        } else if (b0 >= 0xEE && b0 <= 0xEF) {
            /* 3 bytes: 0xEE..0xEF 0x80..0xBF 0x80..0xBF */
            if (i + 2 >= len) return false;
            uint8_t b1 = data[i + 1];
            uint8_t b2 = data[i + 2];
            if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80) return false;
            i += 3;
        } else if (b0 == 0xF0) {
            /* 4 bytes: 0xF0 0x90..0xBF 0x80..0xBF 0x80..0xBF (disallowing overlong sequences) */
            if (i + 3 >= len) return false;
            uint8_t b1 = data[i + 1];
            uint8_t b2 = data[i + 2];
            uint8_t b3 = data[i + 3];
            if (b1 < 0x90 || b1 > 0xBF || (b2 & 0xC0) != 0x80 || (b3 & 0xC0) != 0x80) return false;
            i += 4;
        } else if (b0 >= 0xF1 && b0 <= 0xF3) {
            /* 4 bytes: 0xF1..0xF3 0x80..0xBF 0x80..0xBF 0x80..0xBF */
            if (i + 3 >= len) return false;
            uint8_t b1 = data[i + 1];
            uint8_t b2 = data[i + 2];
            uint8_t b3 = data[i + 3];
            if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80 || (b3 & 0xC0) != 0x80) return false;
            i += 4;
        } else if (b0 == 0xF4) {
            /* 4 bytes: 0xF4 0x80..0x8F 0x80..0xBF 0x80..0xBF (disallowing code points > 0x10FFFF) */
            if (i + 3 >= len) return false;
            uint8_t b1 = data[i + 1];
            uint8_t b2 = data[i + 2];
            uint8_t b3 = data[i + 3];
            if (b1 < 0x80 || b1 > 0x8F || (b2 & 0xC0) != 0x80 || (b3 & 0xC0) != 0x80) return false;
            i += 4;
        } else {
            return false;
        }
    }
    return true;
}

wire_status_t encode_canonical_identity(
    const access_identity_t *ident,
    size_t max_identity_bytes,
    uint8_t *out_buf,
    size_t out_buf_cap,
    size_t *out_len
) {
    if (!ident || !out_buf || !out_len) {
        return WIRE_ERR_INVALID_ARG;
    }

    if (max_identity_bytes == 0 || max_identity_bytes > RGW_TIERING_MAX_IDENTITY_BYTES) {
        max_identity_bytes = RGW_TIERING_MAX_IDENTITY_BYTES;
    }

    /* Required fields: bucket instance, bucket name, object key */
    if (ident->bucket_len == 0 || !ident->bucket ||
        ident->bucket_name_len == 0 || !ident->bucket_name ||
        ident->object_key_len == 0 || !ident->object_key) {
        return WIRE_ERR_EMPTY_REQUIRED;
    }

    /* Check raw 0xFF delimiter byte (section 5: raw text fields must not contain 0xFF) */
    if (has_raw_ff(ident->tenant, ident->tenant_len) ||
        has_raw_ff(ident->bucket, ident->bucket_len) ||
        has_raw_ff(ident->bucket_name, ident->bucket_name_len) ||
        has_raw_ff(ident->object_key, ident->object_key_len) ||
        has_raw_ff(ident->instance, ident->instance_len)) {
        return WIRE_ERR_RAW_FF_NOT_ALLOWED;
    }

    /* Strict UTF-8 validation on object_key */
    if (!is_valid_utf8((const uint8_t *)ident->object_key, ident->object_key_len)) {
        return WIRE_ERR_INVALID_UTF8;
    }

    /* Embedded NUL byte checks */
    if (has_embedded_nul(ident->tenant, ident->tenant_len) ||
        has_embedded_nul(ident->bucket, ident->bucket_len) ||
        has_embedded_nul(ident->bucket_name, ident->bucket_name_len) ||
        has_embedded_nul(ident->object_key, ident->object_key_len) ||
        has_embedded_nul(ident->instance, ident->instance_len)) {
        return WIRE_ERR_EMBEDDED_NUL;
    }

    /* Normalization and validation of kind / instance (section 4.4) */
    if (ident->kind == 'u') {
        if (ident->instance_len != 0) {
            return WIRE_ERR_INVALID_INSTANCE;
        }
    } else if (ident->kind == 'v') {
        if (ident->instance_len == 0 || !ident->instance) {
            return WIRE_ERR_INVALID_INSTANCE;
        }
        if (ident->instance_len == 4 && memcmp(ident->instance, "null", 4) == 0) {
            return WIRE_ERR_INVALID_INSTANCE;
        }
    } else {
        return WIRE_ERR_INVALID_KIND;
    }

    /* Bounds and integer overflow checks */
    if (ident->tenant_len > UINT32_MAX ||
        ident->bucket_len > UINT32_MAX ||
        ident->bucket_name_len > UINT32_MAX ||
        ident->object_key_len > UINT32_MAX ||
        ident->instance_len > UINT32_MAX) {
        return WIRE_ERR_OVERFLOW;
    }

    /* Total payload length: LP(T) + LP(B) + LP(BN) + LP(K) + kind + LP(I) */
    size_t total_len = 4 + ident->tenant_len +
                       4 + ident->bucket_len +
                       4 + ident->bucket_name_len +
                       4 + ident->object_key_len +
                       1 +
                       4 + ident->instance_len;

    if (total_len > max_identity_bytes || total_len > RGW_TIERING_MAX_IDENTITY_BYTES) {
        return WIRE_ERR_IDENTITY_TOO_LARGE;
    }

    if (total_len > out_buf_cap) {
        return WIRE_ERR_BUFFER_TOO_SMALL;
    }

    uint8_t *p = out_buf;

    /* tenant */
    write_u32be(p, (uint32_t)ident->tenant_len);
    p += 4;
    if (ident->tenant_len > 0) {
        memcpy(p, ident->tenant, ident->tenant_len);
        p += ident->tenant_len;
    }

    /* bucket instance */
    write_u32be(p, (uint32_t)ident->bucket_len);
    p += 4;
    memcpy(p, ident->bucket, ident->bucket_len);
    p += ident->bucket_len;

    /* bucket name */
    write_u32be(p, (uint32_t)ident->bucket_name_len);
    p += 4;
    memcpy(p, ident->bucket_name, ident->bucket_name_len);
    p += ident->bucket_name_len;

    /* object_key */
    write_u32be(p, (uint32_t)ident->object_key_len);
    p += 4;
    memcpy(p, ident->object_key, ident->object_key_len);
    p += ident->object_key_len;

    /* kind: exactly one raw byte */
    *p++ = (uint8_t)ident->kind;

    /* instance */
    write_u32be(p, (uint32_t)ident->instance_len);
    p += 4;
    if (ident->instance_len > 0) {
        memcpy(p, ident->instance, ident->instance_len);
        p += ident->instance_len;
    }

    *out_len = total_len;
    return WIRE_OK;
}

wire_status_t format_wire_packet(
    const uint8_t *canonical,
    size_t canonical_len,
    uint8_t *out_pkt,
    size_t out_pkt_cap,
    size_t *out_pkt_len
) {
    if (!canonical || !out_pkt || !out_pkt_len) {
        return WIRE_ERR_INVALID_ARG;
    }

    if (canonical_len == 0 || canonical_len > RGW_TIERING_MAX_IDENTITY_BYTES) {
        return WIRE_ERR_IDENTITY_TOO_LARGE;
    }

    size_t total_pkt_len = RGW_TIERING_HEADER_SIZE + canonical_len;
    if (total_pkt_len > out_pkt_cap || total_pkt_len > RGW_TIERING_MAX_PACKET_SIZE) {
        return WIRE_ERR_BUFFER_TOO_SMALL;
    }

    /* Offset 0..3: magic RGWA */
    memcpy(out_pkt, RGW_TIERING_MAGIC, 4);

    /* Offset 4: wire version 0x01 (AccessEventV1) */
    out_pkt[4] = RGW_TIERING_WIRE_VERSION;

    /* Offset 5: flags 0x00 */
    out_pkt[5] = RGW_TIERING_WIRE_FLAGS;

    /* Offset 6..7: reserved 0x0000 */
    out_pkt[6] = 0x00;
    out_pkt[7] = 0x00;

    /* Offset 8..11: canonical_len big-endian */
    write_u32be(out_pkt + 8, (uint32_t)canonical_len);

    /* Offset 12..: canonical payload bytes */
    memcpy(out_pkt + RGW_TIERING_HEADER_SIZE, canonical, canonical_len);

    *out_pkt_len = total_pkt_len;
    return WIRE_OK;
}

wire_status_t parse_wire_packet(
    const uint8_t *in_pkt,
    size_t in_pkt_len,
    size_t max_identity_bytes,
    const uint8_t **out_canonical,
    size_t *out_canonical_len,
    access_identity_t *out_ident
) {
    if (!in_pkt || in_pkt_len < RGW_TIERING_HEADER_SIZE) {
        return WIRE_ERR_TRUNCATED;
    }

    if (max_identity_bytes == 0 || max_identity_bytes > RGW_TIERING_MAX_IDENTITY_BYTES) {
        max_identity_bytes = RGW_TIERING_MAX_IDENTITY_BYTES;
    }

    /* Validate header magic, version, flags, reserved */
    if (memcmp(in_pkt, RGW_TIERING_MAGIC, 4) != 0) {
        return WIRE_ERR_BAD_MAGIC;
    }
    if (in_pkt[4] != RGW_TIERING_WIRE_VERSION) {
        return WIRE_ERR_BAD_VERSION;
    }
    if (in_pkt[5] != RGW_TIERING_WIRE_FLAGS) {
        return WIRE_ERR_BAD_FLAGS;
    }
    if (in_pkt[6] != 0x00 || in_pkt[7] != 0x00) {
        return WIRE_ERR_BAD_RESERVED;
    }

    uint32_t canonical_len = read_u32be(in_pkt + 8);
    if (canonical_len == 0 || canonical_len > max_identity_bytes) {
        return WIRE_ERR_IDENTITY_TOO_LARGE;
    }

    if (in_pkt_len != RGW_TIERING_HEADER_SIZE + (size_t)canonical_len) {
        return WIRE_ERR_LENGTH_MISMATCH;
    }

    const uint8_t *c = in_pkt + RGW_TIERING_HEADER_SIZE;
    if (out_canonical) {
        *out_canonical = c;
    }
    if (out_canonical_len) {
        *out_canonical_len = (size_t)canonical_len;
    }

    /* Parse each field from the canonical payload */
    size_t offset = 0;

    /* 1. tenant */
    if (offset + 4 > canonical_len) return WIRE_ERR_TRUNCATED;
    uint32_t t_len = read_u32be(c + offset);
    offset += 4;
    if (offset + t_len > canonical_len) return WIRE_ERR_TRUNCATED;
    const char *tenant = (const char *)(c + offset);
    offset += t_len;

    /* 2. bucket instance */
    if (offset + 4 > canonical_len) return WIRE_ERR_TRUNCATED;
    uint32_t b_len = read_u32be(c + offset);
    offset += 4;
    if (offset + b_len > canonical_len) return WIRE_ERR_TRUNCATED;
    const char *bucket = (const char *)(c + offset);
    offset += b_len;

    /* 3. bucket name */
    if (offset + 4 > canonical_len) return WIRE_ERR_TRUNCATED;
    uint32_t bn_len = read_u32be(c + offset);
    offset += 4;
    if (offset + bn_len > canonical_len) return WIRE_ERR_TRUNCATED;
    const char *bucket_name = (const char *)(c + offset);
    offset += bn_len;

    /* 4. object_key */
    if (offset + 4 > canonical_len) return WIRE_ERR_TRUNCATED;
    uint32_t k_len = read_u32be(c + offset);
    offset += 4;
    if (offset + k_len > canonical_len) return WIRE_ERR_TRUNCATED;
    const char *key = (const char *)(c + offset);
    offset += k_len;

    /* 5. kind */
    if (offset + 1 > canonical_len) return WIRE_ERR_TRUNCATED;
    char kind = (char)c[offset];
    offset += 1;

    /* 6. instance */
    if (offset + 4 > canonical_len) return WIRE_ERR_TRUNCATED;
    uint32_t i_len = read_u32be(c + offset);
    offset += 4;
    if (offset + i_len > canonical_len) return WIRE_ERR_TRUNCATED;
    const char *instance = (const char *)(c + offset);
    offset += i_len;

    if (offset != canonical_len) {
        return WIRE_ERR_LENGTH_MISMATCH;
    }

    /* Validate semantic constraints */
    if (b_len == 0 || bn_len == 0 || k_len == 0) {
        return WIRE_ERR_EMPTY_REQUIRED;
    }
    if (has_raw_ff(tenant, t_len) ||
        has_raw_ff(bucket, b_len) ||
        has_raw_ff(bucket_name, bn_len) ||
        has_raw_ff(key, k_len) ||
        has_raw_ff(instance, i_len)) {
        return WIRE_ERR_RAW_FF_NOT_ALLOWED;
    }
    if (!is_valid_utf8((const uint8_t *)key, k_len)) {
        return WIRE_ERR_INVALID_UTF8;
    }
    if (has_embedded_nul(tenant, t_len) ||
        has_embedded_nul(bucket, b_len) ||
        has_embedded_nul(bucket_name, bn_len) ||
        has_embedded_nul(key, k_len) ||
        has_embedded_nul(instance, i_len)) {
        return WIRE_ERR_EMBEDDED_NUL;
    }

    if (kind == 'u') {
        if (i_len != 0) return WIRE_ERR_INVALID_INSTANCE;
    } else if (kind == 'v') {
        if (i_len == 0 || (i_len == 4 && memcmp(instance, "null", 4) == 0)) {
            return WIRE_ERR_INVALID_INSTANCE;
        }
    } else {
        return WIRE_ERR_INVALID_KIND;
    }

    if (out_ident) {
        out_ident->tenant = tenant;
        out_ident->tenant_len = t_len;
        out_ident->bucket = bucket;
        out_ident->bucket_len = b_len;
        out_ident->bucket_name = bucket_name;
        out_ident->bucket_name_len = bn_len;
        out_ident->object_key = key;
        out_ident->object_key_len = k_len;
        out_ident->kind = kind;
        out_ident->instance = instance;
        out_ident->instance_len = i_len;
    }

    return WIRE_OK;
}

uint32_t djb32_hash(const uint8_t *data, size_t len) {
    uint32_t h = 5381;
    if (!data) return h;
    for (size_t i = 0; i < len; ++i) {
        h = (uint32_t)(h * 33 + (uint32_t)data[i]);
    }
    return h;
}
