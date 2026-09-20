#ifndef COUNTER_CODEC_H
#define COUNTER_CODEC_H

#include <stddef.h>
#include <stdint.h>

#define COUNTER_CODEC_OK 0
#define COUNTER_CODEC_INVALID -1
#define COUNTER_CODEC_OVERFLOW -2

#define COUNTER_CODEC_MAX_DIGITS 19

/* Output buffer size: at least 20 bytes (up to 19 decimal digits + NUL) */
#define COUNTER_CODEC_BUFFER_SIZE 32

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Encodes the initial counter value ("1") for an absent OMAP key.
 *
 * @param out_buf       Destination buffer for the decimal representation.
 * @param out_buf_size  Capacity of out_buf (must be at least 2 bytes).
 * @param out_len       Receives the length of the formatted string (always 1).
 * @return              COUNTER_CODEC_OK on success, or COUNTER_CODEC_INVALID on buffer error.
 */
int counter_codec_absent(char *out_buf, size_t out_buf_size, size_t *out_len);

/**
 * Strictly parses a decimal ASCII string representation of a signed 64-bit integer,
 * verifies it is nonnegative and does not overflow INT64_MAX, increments it by 1,
 * and formats the result as a canonical ASCII decimal string.
 *
 * Rules:
 * - input must not be NULL, and input_len must be between 1 and 19 bytes inclusive.
 * - every character must be an ASCII digit ('0'..'9').
 * - leading zeros are forbidden unless the value is exactly "0" (length 1).
 * - values that exceed INT64_MAX or equal INT64_MAX return COUNTER_CODEC_OVERFLOW.
 * - output is formatted without leading zeros, locale effects, whitespace, or newlines.
 *
 * @param input         Pointer to the raw input byte buffer.
 * @param input_len     Length of the input in bytes.
 * @param out_buf       Destination buffer for the incremented decimal string.
 * @param out_buf_size  Capacity of out_buf (must be at least 20 bytes).
 * @param out_len       Receives the exact length of the incremented string.
 * @return              COUNTER_CODEC_OK on success,
 *                      COUNTER_CODEC_INVALID if malformed or non-decimal,
 *                      COUNTER_CODEC_OVERFLOW if value >= INT64_MAX or exceeds 64-bit range.
 */
int counter_codec_parse_and_increment(const char *input, size_t input_len,
                                      char *out_buf, size_t out_buf_size,
                                      size_t *out_len);

#ifdef __cplusplus
}
#endif

#endif /* COUNTER_CODEC_H */
