// SPDX-License-Identifier: LGPL-2.1-or-later
#ifndef RGW_TIERING_ACCESS_WIRE_H
#define RGW_TIERING_ACCESS_WIRE_H

#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Wire protocol v1 header constants: AccessEventV1 (AGENTS_PLAN v3, section 6.1).
 * Single active wire contract (no legacy fallback).
 * Fixed 12-byte framing:
 * - 0..3: ASCII "RGWA" (0x52, 0x47, 0x57, 0x41)
 * - 4: Protocol wire version 0x01 (AccessEventV1)
 * - 5: Reserved flags 0x00
 * - 6..7: Reserved zeros 0x0000
 * - 8..11: Payload length N in unsigned 32-bit big-endian bytes
 */
#define RGW_TIERING_MAGIC "RGWA"
#define RGW_TIERING_WIRE_VERSION 0x01
#define RGW_TIERING_WIRE_FLAGS 0x00
#define RGW_TIERING_WIRE_RESERVED 0x0000

#define RGW_TIERING_HEADER_SIZE 12
#define RGW_TIERING_MAX_IDENTITY_BYTES 4096
#define RGW_TIERING_MAX_PACKET_SIZE (RGW_TIERING_HEADER_SIZE + RGW_TIERING_MAX_IDENTITY_BYTES)
#define RGW_TIERING_STORAGE_KEY_DELIMITER ((uint8_t)0xFF)

typedef enum {
    WIRE_OK = 0,
    WIRE_ERR_INVALID_ARG = 1,
    WIRE_ERR_BUFFER_TOO_SMALL = 2,
    WIRE_ERR_OVERFLOW = 3,
    WIRE_ERR_EMBEDDED_NUL = 4,
    WIRE_ERR_EMPTY_REQUIRED = 5,
    WIRE_ERR_INVALID_KIND = 6,
    WIRE_ERR_INVALID_INSTANCE = 7,
    WIRE_ERR_IDENTITY_TOO_LARGE = 8,
    WIRE_ERR_BAD_MAGIC = 9,
    WIRE_ERR_BAD_VERSION = 10,
    WIRE_ERR_BAD_FLAGS = 11,
    WIRE_ERR_BAD_RESERVED = 12,
    WIRE_ERR_LENGTH_MISMATCH = 13,
    WIRE_ERR_TRUNCATED = 14,
    WIRE_ERR_RAW_FF_NOT_ALLOWED = 15,
    WIRE_ERR_INVALID_UTF8 = 16
} wire_status_t;

/*
 * access_identity_t holds extracted and normalized identity fields from an RGW request:
 * - tenant: Tenant ID string (may be empty if un-tenanted)
 * - bucket: Bucket instance ID string (from Request.Bucket.Id or fallback Marker)
 * - bucket_name: User-facing bucket name (from Request.Bucket.Name, for auto-bootstrap)
 * - object_key: Object name (must be valid UTF-8, no NUL, no raw 0xFF delimiter byte)
 * - kind: 'u' (null/unversioned) or 'v' (versioned with non-null ID)
 * - instance: Normalized version ID string (empty if kind == 'u')
 */
typedef struct {
    const char *tenant;
    size_t tenant_len;
    const char *bucket;
    size_t bucket_len;
    const char *bucket_name;
    size_t bucket_name_len;
    const char *object_key;
    size_t object_key_len;
    char kind; /* 'u' or 'v' */
    const char *instance;
    size_t instance_len;
} access_identity_t;

/* Validates whether data constitutes a well-formed UTF-8 byte sequence (RFC 3629). */
bool is_valid_utf8(const uint8_t *data, size_t len);

/* Encodes canonical payload v2 into out_buf. Returns written byte length in *out_len. */
wire_status_t encode_canonical_identity(
    const access_identity_t *ident,
    size_t max_identity_bytes,
    uint8_t *out_buf,
    size_t out_buf_cap,
    size_t *out_len
);

/* Formats complete wire packet v2 from canonical payload. Returns packet size in *out_pkt_len. */
wire_status_t format_wire_packet(
    const uint8_t *canonical,
    size_t canonical_len,
    uint8_t *out_pkt,
    size_t out_pkt_cap,
    size_t *out_pkt_len
);

/* Decodes and validates complete wire packet v2 (zero-copy view). */
wire_status_t parse_wire_packet(
    const uint8_t *in_pkt,
    size_t in_pkt_len,
    size_t max_identity_bytes,
    const uint8_t **out_canonical,
    size_t *out_canonical_len,
    access_identity_t *out_ident
);

/* Computes 32-bit unsigned DJB hash over data (modulo 2^32). */
uint32_t djb32_hash(const uint8_t *data, size_t len);

#ifdef __cplusplus
}
#endif

#endif /* RGW_TIERING_ACCESS_WIRE_H */
