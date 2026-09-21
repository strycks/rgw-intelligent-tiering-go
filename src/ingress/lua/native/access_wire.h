#ifndef RGW_TIERING_ACCESS_WIRE_H
#define RGW_TIERING_ACCESS_WIRE_H

#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

#define RGW_TIERING_MAGIC "RGWA"
#define RGW_TIERING_WIRE_VERSION 0x01
#define RGW_TIERING_WIRE_FLAGS 0x00
#define RGW_TIERING_WIRE_RESERVED 0x0000

#define RGW_TIERING_HEADER_SIZE 12
#define RGW_TIERING_MAX_IDENTITY_BYTES 4096
#define RGW_TIERING_MAX_PACKET_SIZE (RGW_TIERING_HEADER_SIZE + RGW_TIERING_MAX_IDENTITY_BYTES)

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
    WIRE_ERR_TRUNCATED = 14
} wire_status_t;

typedef struct {
    const char *tenant;
    size_t tenant_len;
    const char *bucket;
    size_t bucket_len;
    const char *object_key;
    size_t object_key_len;
    char kind; /* 'u' or 'v' */
    const char *instance;
    size_t instance_len;
} access_identity_t;

/* Encode canonical identity into out_buf. Returns bytes written in *out_len. */
wire_status_t encode_canonical_identity(
    const access_identity_t *ident,
    size_t max_identity_bytes,
    uint8_t *out_buf,
    size_t out_buf_cap,
    size_t *out_len
);

/* Format complete wire packet from canonical identity. Returns total packet bytes in *out_pkt_len. */
wire_status_t format_wire_packet(
    const uint8_t *canonical,
    size_t canonical_len,
    uint8_t *out_pkt,
    size_t out_pkt_cap,
    size_t *out_pkt_len
);

/* Decode and validate full wire packet. Returns pointers inside in_pkt (zero-copy view). */
wire_status_t parse_wire_packet(
    const uint8_t *in_pkt,
    size_t in_pkt_len,
    size_t max_identity_bytes,
    const uint8_t **out_canonical,
    size_t *out_canonical_len,
    access_identity_t *out_ident
);

/* Compute 32-bit unsigned DJB hash over data. */
uint32_t djb32_hash(const uint8_t *data, size_t len);

/* Compute Base64url (RFC 4648 §5, unpadded) encoding of data. Returns written chars in *out_len. */
wire_status_t base64url_encode(
    const uint8_t *data,
    size_t len,
    char *out_buf,
    size_t out_buf_cap,
    size_t *out_len
);

#ifdef __cplusplus
}
#endif

#endif /* RGW_TIERING_ACCESS_WIRE_H */
