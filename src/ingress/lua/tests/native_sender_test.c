#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <errno.h>

#include "../native/access_wire.h"

static void test_golden_vector_1(void) {
    /* Vector 1: Unversioned Object without Tenant */
    access_identity_t ident = {
        .tenant = "",
        .tenant_len = 0,
        .bucket = "my-bucket",
        .bucket_len = 9,
        .object_key = "photos/cat.jpg",
        .object_key_len = 14,
        .kind = 'u',
        .instance = "",
        .instance_len = 0
    };

    uint8_t canonical[RGW_TIERING_MAX_IDENTITY_BYTES];
    size_t canonical_len = 0;
    wire_status_t ws = encode_canonical_identity(&ident, 4096, canonical, sizeof(canonical), &canonical_len);
    assert(ws == WIRE_OK);
    assert(canonical_len == 40);

    /* Check hash */
    uint32_t h = djb32_hash(canonical, canonical_len);
    assert(h == 983394357U);

    /* Check Base64url */
    char b64[128];
    size_t b64_len = 0;
    ws = base64url_encode(canonical, canonical_len, b64, sizeof(b64), &b64_len);
    assert(ws == WIRE_OK);
    assert(strcmp(b64, "AAAAAAAAAAlteS1idWNrZXQAAAAOcGhvdG9zL2NhdC5qcGd1AAAAAA") == 0);

    /* Format wire packet */
    uint8_t pkt[RGW_TIERING_MAX_PACKET_SIZE];
    size_t pkt_len = 0;
    ws = format_wire_packet(canonical, canonical_len, pkt, sizeof(pkt), &pkt_len);
    assert(ws == WIRE_OK);
    assert(pkt_len == 52);

    /* Parse wire packet */
    const uint8_t *parsed_canonical = NULL;
    size_t parsed_canonical_len = 0;
    access_identity_t parsed_ident;
    ws = parse_wire_packet(pkt, pkt_len, 4096, &parsed_canonical, &parsed_canonical_len, &parsed_ident);
    assert(ws == WIRE_OK);
    assert(parsed_canonical_len == canonical_len);
    assert(memcmp(parsed_canonical, canonical, canonical_len) == 0);
    assert(parsed_ident.tenant_len == 0);
    assert(parsed_ident.bucket_len == 9 && memcmp(parsed_ident.bucket, "my-bucket", 9) == 0);
    assert(parsed_ident.object_key_len == 14 && memcmp(parsed_ident.object_key, "photos/cat.jpg", 14) == 0);
    assert(parsed_ident.kind == 'u');
    assert(parsed_ident.instance_len == 0);

    printf("PASS: test_golden_vector_1\n");
}

static void test_golden_vector_2(void) {
    /* Vector 2: Versioned Object with Tenant */
    access_identity_t ident = {
        .tenant = "tenant1",
        .tenant_len = 7,
        .bucket = "data-bucket",
        .bucket_len = 11,
        .object_key = "docs/report.pdf",
        .object_key_len = 15,
        .kind = 'v',
        .instance = "3/L.abcdef1234",
        .instance_len = 14
    };

    uint8_t canonical[RGW_TIERING_MAX_IDENTITY_BYTES];
    size_t canonical_len = 0;
    wire_status_t ws = encode_canonical_identity(&ident, 4096, canonical, sizeof(canonical), &canonical_len);
    assert(ws == WIRE_OK);
    assert(canonical_len == 64);

    uint32_t h = djb32_hash(canonical, canonical_len);
    assert(h == 2389143425U);

    char b64[128];
    size_t b64_len = 0;
    ws = base64url_encode(canonical, canonical_len, b64, sizeof(b64), &b64_len);
    assert(ws == WIRE_OK);
    assert(strcmp(b64, "AAAAB3RlbmFudDEAAAALZGF0YS1idWNrZXQAAAAPZG9jcy9yZXBvcnQucGRmdgAAAA4zL0wuYWJjZGVmMTIzNA") == 0);

    uint8_t pkt[RGW_TIERING_MAX_PACKET_SIZE];
    size_t pkt_len = 0;
    ws = format_wire_packet(canonical, canonical_len, pkt, sizeof(pkt), &pkt_len);
    assert(ws == WIRE_OK);
    assert(pkt_len == 76);

    const uint8_t *parsed_canonical = NULL;
    size_t parsed_canonical_len = 0;
    access_identity_t parsed_ident;
    ws = parse_wire_packet(pkt, pkt_len, 4096, &parsed_canonical, &parsed_canonical_len, &parsed_ident);
    assert(ws == WIRE_OK);
    assert(parsed_canonical_len == 64);
    assert(parsed_ident.kind == 'v');
    assert(parsed_ident.instance_len == 14);
    assert(memcmp(parsed_ident.instance, "3/L.abcdef1234", 14) == 0);

    printf("PASS: test_golden_vector_2\n");
}

static void test_golden_vector_3_utf8(void) {
    /* Vector 3: UTF-8 Vietnamese bucket and key */
    const char *bucket = "b\xc3\xa1n-h\xc3\xa0ng"; /* bán-hàng */
    const char *key = "t\xc3\xa0i-li\xe1\xbb\x87u/\xc4\x91\xe1\xbb\x93-th\xe1\xbb\x8b.png"; /* tài-liệu/đồ-thị.png */

    access_identity_t ident = {
        .tenant = "",
        .tenant_len = 0,
        .bucket = bucket,
        .bucket_len = strlen(bucket),
        .object_key = key,
        .object_key_len = strlen(key),
        .kind = 'u',
        .instance = "",
        .instance_len = 0
    };

    uint8_t canonical[RGW_TIERING_MAX_IDENTITY_BYTES];
    size_t canonical_len = 0;
    wire_status_t ws = encode_canonical_identity(&ident, 4096, canonical, sizeof(canonical), &canonical_len);
    assert(ws == WIRE_OK);
    assert(canonical_len == 54);

    uint32_t h = djb32_hash(canonical, canonical_len);
    assert(h == 3211576208U);

    char b64[128];
    size_t b64_len = 0;
    ws = base64url_encode(canonical, canonical_len, b64, sizeof(b64), &b64_len);
    assert(ws == WIRE_OK);
    assert(strcmp(b64, "AAAAAAAAAApiw6FuLWjDoG5nAAAAG3TDoGktbGnhu4d1L8SR4buTLXRo4buLLnBuZ3UAAAAA") == 0);

    uint8_t pkt[RGW_TIERING_MAX_PACKET_SIZE];
    size_t pkt_len = 0;
    ws = format_wire_packet(canonical, canonical_len, pkt, sizeof(pkt), &pkt_len);
    assert(ws == WIRE_OK);
    assert(pkt_len == 66);

    printf("PASS: test_golden_vector_3_utf8\n");
}

static void test_identity_rejection(void) {
    uint8_t buf[256];
    size_t out_len = 0;

    /* Empty bucket */
    access_identity_t bad1 = { "", 0, "", 0, "k", 1, 'u', "", 0 };
    assert(encode_canonical_identity(&bad1, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_EMPTY_REQUIRED);

    /* Empty key */
    access_identity_t bad2 = { "", 0, "b", 1, "", 0, 'u', "", 0 };
    assert(encode_canonical_identity(&bad2, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_EMPTY_REQUIRED);

    /* Embedded NUL in key */
    access_identity_t bad3 = { "", 0, "b", 1, "k\0y", 3, 'u', "", 0 };
    assert(encode_canonical_identity(&bad3, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_EMBEDDED_NUL);

    /* Embedded NUL in bucket */
    access_identity_t bad4 = { "", 0, "b\0t", 3, "k", 1, 'u', "", 0 };
    assert(encode_canonical_identity(&bad4, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_EMBEDDED_NUL);

    /* Embedded NUL in tenant */
    access_identity_t bad5 = { "t\0n", 3, "b", 1, "k", 1, 'u', "", 0 };
    assert(encode_canonical_identity(&bad5, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_EMBEDDED_NUL);

    /* Invalid kind */
    access_identity_t bad6 = { "", 0, "b", 1, "k", 1, 'x', "", 0 };
    assert(encode_canonical_identity(&bad6, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_INVALID_KIND);

    /* 'u' kind with instance */
    access_identity_t bad7 = { "", 0, "b", 1, "k", 1, 'u', "inst", 4 };
    assert(encode_canonical_identity(&bad7, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_INVALID_INSTANCE);

    /* 'v' kind with empty instance */
    access_identity_t bad8 = { "", 0, "b", 1, "k", 1, 'v', "", 0 };
    assert(encode_canonical_identity(&bad8, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_INVALID_INSTANCE);

    /* 'v' kind with literal "null" instance */
    access_identity_t bad9 = { "", 0, "b", 1, "k", 1, 'v', "null", 4 };
    assert(encode_canonical_identity(&bad9, 4096, buf, sizeof(buf), &out_len) == WIRE_ERR_INVALID_INSTANCE);

    /* Exceeding max_identity_bytes */
    access_identity_t ok_id = { "", 0, "bucket", 6, "key", 3, 'u', "", 0 };
    assert(encode_canonical_identity(&ok_id, 20, buf, sizeof(buf), &out_len) == WIRE_ERR_IDENTITY_TOO_LARGE);

    printf("PASS: test_identity_rejection\n");
}

static void test_wire_packet_validation(void) {
    uint8_t pkt[64];
    memset(pkt, 0, sizeof(pkt));

    /* Truncated header */
    assert(parse_wire_packet(pkt, 11, 4096, NULL, NULL, NULL) == WIRE_ERR_TRUNCATED);

    /* Bad magic */
    memcpy(pkt, "BADM", 4);
    pkt[4] = 0x01;
    assert(parse_wire_packet(pkt, 12, 4096, NULL, NULL, NULL) == WIRE_ERR_BAD_MAGIC);

    /* Bad version */
    memcpy(pkt, "RGWA", 4);
    pkt[4] = 0x02;
    assert(parse_wire_packet(pkt, 12, 4096, NULL, NULL, NULL) == WIRE_ERR_BAD_VERSION);

    /* Bad flags */
    pkt[4] = 0x01;
    pkt[5] = 0x01;
    assert(parse_wire_packet(pkt, 12, 4096, NULL, NULL, NULL) == WIRE_ERR_BAD_FLAGS);

    /* Bad reserved */
    pkt[5] = 0x00;
    pkt[6] = 0x01;
    assert(parse_wire_packet(pkt, 12, 4096, NULL, NULL, NULL) == WIRE_ERR_BAD_RESERVED);

    printf("PASS: test_wire_packet_validation\n");
}

static void test_unix_datagram_socket_roundtrip(void) {
    char sock_path[] = "/tmp/test_rgw_tiering_XXXXXX";
    int dir_fd = mkstemp(sock_path);
    assert(dir_fd >= 0);
    close(dir_fd);
    unlink(sock_path);

    int recv_fd = socket(AF_UNIX, SOCK_DGRAM, 0);
    assert(recv_fd >= 0);

    struct sockaddr_un saddr;
    memset(&saddr, 0, sizeof(saddr));
    saddr.sun_family = AF_UNIX;
    strncpy(saddr.sun_path, sock_path, sizeof(saddr.sun_path) - 1);

    int rc = bind(recv_fd, (struct sockaddr *)&saddr, sizeof(saddr));
    assert(rc == 0);

    /* Sender */
    access_identity_t ident = {
        .tenant = "",
        .tenant_len = 0,
        .bucket = "test-bucket",
        .bucket_len = 11,
        .object_key = "data.bin",
        .object_key_len = 8,
        .kind = 'u',
        .instance = "",
        .instance_len = 0
    };
    uint8_t canonical[128];
    size_t canonical_len = 0;
    assert(encode_canonical_identity(&ident, 4096, canonical, sizeof(canonical), &canonical_len) == WIRE_OK);

    uint8_t out_pkt[128];
    size_t out_pkt_len = 0;
    assert(format_wire_packet(canonical, canonical_len, out_pkt, sizeof(out_pkt), &out_pkt_len) == WIRE_OK);

    int send_fd = socket(AF_UNIX, SOCK_DGRAM | SOCK_NONBLOCK, 0);
    assert(send_fd >= 0);
    ssize_t sent = sendto(send_fd, out_pkt, out_pkt_len, 0, (struct sockaddr *)&saddr, sizeof(saddr));
    assert(sent == (ssize_t)out_pkt_len);
    close(send_fd);

    /* Receive */
    uint8_t recv_buf[256];
    ssize_t recvd = recv(recv_fd, recv_buf, sizeof(recv_buf), 0);
    assert(recvd == (ssize_t)out_pkt_len);
    assert(memcmp(recv_buf, out_pkt, out_pkt_len) == 0);

    /* Validate parsed packet */
    access_identity_t parsed_id;
    assert(parse_wire_packet(recv_buf, (size_t)recvd, 4096, NULL, NULL, &parsed_id) == WIRE_OK);
    assert(parsed_id.bucket_len == 11 && memcmp(parsed_id.bucket, "test-bucket", 11) == 0);
    assert(parsed_id.object_key_len == 8 && memcmp(parsed_id.object_key, "data.bin", 8) == 0);

    close(recv_fd);
    unlink(sock_path);

    printf("PASS: test_unix_datagram_socket_roundtrip\n");
}

int main(void) {
    printf("Running pure C sender / wire codec unit tests...\n");
    test_golden_vector_1();
    test_golden_vector_2();
    test_golden_vector_3_utf8();
    test_identity_rejection();
    test_wire_packet_validation();
    test_unix_datagram_socket_roundtrip();
    printf("ALL NATIVE SENDER TESTS PASSED!\n");
    return 0;
}
