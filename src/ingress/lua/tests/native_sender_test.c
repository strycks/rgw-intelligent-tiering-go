// SPDX-License-Identifier: LGPL-2.1-or-later
#define _POSIX_C_SOURCE 200809L

#undef NDEBUG
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <errno.h>

#include "../native/access_wire.h"

static void test_golden_vector_4_minimal(void) {
    /*
     * Golden Vector 4 from Section 7.2 of AGENTS_PLAN v3:
     * T="", B="b", bucket_name="n", object_name="o", raw Instance="null"
     * normalized kind=u, normalized instance=""
     * payload length = 24
     * payload hex = 000000000000000162000000016e000000016f7500000000
     * packet hex  = 524757410100000000000018000000000000000162000000016e000000016f7500000000
     */
    access_identity_t ident = {
        .tenant = "",
        .tenant_len = 0,
        .bucket = "b",
        .bucket_len = 1,
        .bucket_name = "n",
        .bucket_name_len = 1,
        .object_key = "o",
        .object_key_len = 1,
        .kind = 'u',
        .instance = "",
        .instance_len = 0
    };

    uint8_t canonical[RGW_TIERING_MAX_IDENTITY_BYTES];
    size_t canonical_len = 0;
    wire_status_t ws = encode_canonical_identity(&ident, 4096, canonical, sizeof(canonical), &canonical_len);
    assert(ws == WIRE_OK);
    assert(canonical_len == 24);

    const uint8_t expected_payload[24] = {
        0x00, 0x00, 0x00, 0x00,                         /* tenant len = 0 */
        0x00, 0x00, 0x00, 0x01, 'b',                   /* bucket len = 1, "b" */
        0x00, 0x00, 0x00, 0x01, 'n',                   /* bucket_name len = 1, "n" */
        0x00, 0x00, 0x00, 0x01, 'o',                   /* object_key len = 1, "o" */
        'u',                                            /* kind = 'u' */
        0x00, 0x00, 0x00, 0x00                          /* instance len = 0 */
    };
    assert(memcmp(canonical, expected_payload, 24) == 0);

    /* Format wire packet */
    uint8_t pkt[RGW_TIERING_MAX_PACKET_SIZE];
    size_t pkt_len = 0;
    ws = format_wire_packet(canonical, canonical_len, pkt, sizeof(pkt), &pkt_len);
    assert(ws == WIRE_OK);
    assert(pkt_len == 36); /* 12 + 24 */

    const uint8_t expected_pkt[36] = {
        'R', 'G', 'W', 'A',
        0x01, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x18,
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x01, 'b',
        0x00, 0x00, 0x00, 0x01, 'n',
        0x00, 0x00, 0x00, 0x01, 'o',
        'u',
        0x00, 0x00, 0x00, 0x00
    };
    assert(memcmp(pkt, expected_pkt, 36) == 0);

    /* Parse wire packet */
    const uint8_t *parsed_canonical = NULL;
    size_t parsed_canonical_len = 0;
    access_identity_t parsed_ident;
    ws = parse_wire_packet(pkt, pkt_len, 4096, &parsed_canonical, &parsed_canonical_len, &parsed_ident);
    assert(ws == WIRE_OK);
    assert(parsed_canonical_len == 24);
    assert(memcmp(parsed_canonical, canonical, canonical_len) == 0);
    assert(parsed_ident.tenant_len == 0);
    assert(parsed_ident.bucket_len == 1 && parsed_ident.bucket[0] == 'b');
    assert(parsed_ident.bucket_name_len == 1 && parsed_ident.bucket_name[0] == 'n');
    assert(parsed_ident.object_key_len == 1 && parsed_ident.object_key[0] == 'o');
    assert(parsed_ident.kind == 'u');
    assert(parsed_ident.instance_len == 0);

    printf("PASS: test_golden_vector_4_minimal\n");
}

static void test_utf8_vietnamese_vector(void) {
    /*
     * Test Vector with multibyte UTF-8 characters:
     * Tenant: "tenant1"
     * Bucket: "zone.123.4"
     * Bucket Name: "bán-hàng"
     * Object Key: "tài-liệu/đồ-thị.png"
     * Kind: 'v', Instance: "V1"
     */
    const char *bn = "b\xc3\xa1n-h\xc3\xa0ng";
    const char *key = "t\xc3\xa0i-li\xe1\xbb\x87u/\xc4\x91\xe1\xbb\x93-th\xe1\xbb\x8b.png";
    access_identity_t ident = {
        .tenant = "tenant1",
        .tenant_len = 7,
        .bucket = "zone.123.4",
        .bucket_len = 10,
        .bucket_name = bn,
        .bucket_name_len = strlen(bn),
        .object_key = key,
        .object_key_len = strlen(key),
        .kind = 'v',
        .instance = "V1",
        .instance_len = 2
    };

    uint8_t canonical[RGW_TIERING_MAX_IDENTITY_BYTES];
    size_t canonical_len = 0;
    wire_status_t ws = encode_canonical_identity(&ident, 4096, canonical, sizeof(canonical), &canonical_len);
    assert(ws == WIRE_OK);

    uint8_t pkt[RGW_TIERING_MAX_PACKET_SIZE];
    size_t pkt_len = 0;
    ws = format_wire_packet(canonical, canonical_len, pkt, sizeof(pkt), &pkt_len);
    assert(ws == WIRE_OK);

    const uint8_t *parsed_canonical = NULL;
    size_t parsed_canonical_len = 0;
    access_identity_t parsed_ident;
    ws = parse_wire_packet(pkt, pkt_len, 4096, &parsed_canonical, &parsed_canonical_len, &parsed_ident);
    assert(ws == WIRE_OK);
    assert(parsed_ident.kind == 'v');
    assert(parsed_ident.instance_len == 2 && memcmp(parsed_ident.instance, "V1", 2) == 0);
    assert(parsed_ident.object_key_len == strlen(key) && memcmp(parsed_ident.object_key, key, strlen(key)) == 0);

    printf("PASS: test_utf8_vietnamese_vector\n");
}

static void test_raw_ff_rejection(void) {
    uint8_t buf[256];
    size_t out_len = 0;

    /* Raw 0xFF in object_key must be rejected */
    access_identity_t bad_key = {
        .tenant = "", .tenant_len = 0,
        .bucket = "b", .bucket_len = 1,
        .bucket_name = "n", .bucket_name_len = 1,
        .object_key = "rep\xffort", .object_key_len = 7,
        .kind = 'u', .instance = "", .instance_len = 0
    };
    assert(encode_canonical_identity(&bad_key, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_RAW_FF_NOT_ALLOWED);

    /* Raw 0xFF in instance must be rejected */
    access_identity_t bad_inst = {
        .tenant = "", .tenant_len = 0,
        .bucket = "b", .bucket_len = 1,
        .bucket_name = "n", .bucket_name_len = 1,
        .object_key = "report", .object_key_len = 6,
        .kind = 'v', .instance = "12\xff" "3", .instance_len = 4
    };
    assert(encode_canonical_identity(&bad_inst, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_RAW_FF_NOT_ALLOWED);

    /* Raw 0xFF in bucket_name must be rejected */
    access_identity_t bad_bn = {
        .tenant = "", .tenant_len = 0,
        .bucket = "b", .bucket_len = 1,
        .bucket_name = "n\xffm", .bucket_name_len = 3,
        .object_key = "report", .object_key_len = 6,
        .kind = 'u', .instance = "", .instance_len = 0
    };
    assert(encode_canonical_identity(&bad_bn, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_RAW_FF_NOT_ALLOWED);

    printf("PASS: test_raw_ff_rejection\n");
}

static void test_invalid_utf8_rejection(void) {
    uint8_t buf[256];
    size_t out_len = 0;

    /* Invalid UTF-8 sequence in object_key (e.g. 0x80 alone) */
    access_identity_t bad_utf8 = {
        .tenant = "", .tenant_len = 0,
        .bucket = "b", .bucket_len = 1,
        .bucket_name = "n", .bucket_name_len = 1,
        .object_key = "bad\x80key", .object_key_len = 7,
        .kind = 'u', .instance = "", .instance_len = 0
    };
    assert(encode_canonical_identity(&bad_utf8, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_INVALID_UTF8);

    printf("PASS: test_invalid_utf8_rejection\n");
}

static void test_identity_rejection(void) {
    uint8_t buf[256];
    size_t out_len = 0;

    /* Empty bucket instance */
    access_identity_t bad1 = { "", 0, "", 0, "n", 1, "k", 1, 'u', "", 0 };
    assert(encode_canonical_identity(&bad1, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_EMPTY_REQUIRED);

    /* Empty bucket name */
    access_identity_t bad1b = { "", 0, "b", 1, "", 0, "k", 1, 'u', "", 0 };
    assert(encode_canonical_identity(&bad1b, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_EMPTY_REQUIRED);

    /* Empty object key */
    access_identity_t bad2 = { "", 0, "b", 1, "n", 1, "", 0, 'u', "", 0 };
    assert(encode_canonical_identity(&bad2, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_EMPTY_REQUIRED);

    /* Embedded NUL in key */
    access_identity_t bad3 = { "", 0, "b", 1, "n", 1, "k\0y", 3, 'u', "", 0 };
    assert(encode_canonical_identity(&bad3, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_EMBEDDED_NUL);

    /* Invalid kind */
    access_identity_t bad6 = { "", 0, "b", 1, "n", 1, "k", 1, 'x', "", 0 };
    assert(encode_canonical_identity(&bad6, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_INVALID_KIND);

    /* 'u' kind with non-empty instance */
    access_identity_t bad7 = { "", 0, "b", 1, "n", 1, "k", 1, 'u', "inst", 4 };
    assert(encode_canonical_identity(&bad7, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_INVALID_INSTANCE);

    /* 'v' kind with empty instance */
    access_identity_t bad8 = { "", 0, "b", 1, "n", 1, "k", 1, 'v', "", 0 };
    assert(encode_canonical_identity(&bad8, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_INVALID_INSTANCE);

    /* 'v' kind with literal "null" instance */
    access_identity_t bad9 = { "", 0, "b", 1, "n", 1, "k", 1, 'v', "null", 4 };
    assert(encode_canonical_identity(&bad9, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_INVALID_INSTANCE);

    printf("PASS: test_identity_rejection\n");
}

int main(void) {
    test_golden_vector_4_minimal();
    test_utf8_vietnamese_vector();
    test_raw_ff_rejection();
    test_invalid_utf8_rejection();
    test_identity_rejection();
    printf("ALL NATIVE WIRE TESTS PASSED.\n");
    return 0;
}
