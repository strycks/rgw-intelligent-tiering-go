#include "counter_codec.h"

/* Formats the initial counter value for absent keys */
int counter_codec_absent(char *out_buf, size_t out_buf_size, size_t *out_len) {
    if (out_buf == NULL || out_buf_size < 2 || out_len == NULL) {
        return COUNTER_CODEC_INVALID;
    }
    out_buf[0] = '1';
    out_buf[1] = '\0';
    *out_len = 1;
    return COUNTER_CODEC_OK;
}

/* Parses and increments an existing decimal counter string with int64 overflow guarding */
int counter_codec_parse_and_increment(const char *input, size_t input_len,
                                      char *out_buf, size_t out_buf_size,
                                      size_t *out_len) {
    if (input == NULL || input_len == 0) {
        return COUNTER_CODEC_INVALID;
    }
    if (out_buf == NULL || out_buf_size < 2 || out_len == NULL) {
        return COUNTER_CODEC_INVALID;
    }

    /* All characters must be ASCII decimal digits */
    for (size_t i = 0; i < input_len; i++) {
        unsigned char c = (unsigned char)input[i];
        if (c < '0' || c > '9') {
            return COUNTER_CODEC_INVALID;
        }
    }

    /* Canonical decimal cannot have leading zeros unless the string is exactly "0" */
    if (input_len > 1 && input[0] == '0') {
        return COUNTER_CODEC_INVALID;
    }

    /* An int64_t decimal cannot exceed 19 digits (INT64_MAX has 19 digits) */
    if (input_len > COUNTER_CODEC_MAX_DIGITS) {
        return COUNTER_CODEC_OVERFLOW;
    }

    /* Accumulate value with overflow guard before multiplying and adding digit */
    uint64_t val = 0;
    for (size_t i = 0; i < input_len; i++) {
        uint64_t d = (uint64_t)(input[i] - '0');
        if (val > ((uint64_t)INT64_MAX - d) / 10ULL) {
            return COUNTER_CODEC_OVERFLOW;
        }
        val = val * 10ULL + d;
    }

    /* Saturated at INT64_MAX: cannot increment within signed 64-bit integer domain */
    if (val == (uint64_t)INT64_MAX) {
        return COUNTER_CODEC_OVERFLOW;
    }

    val += 1ULL;

    /* Format decimal number into buffer without locale or float conversion */
    char temp[32];
    size_t temp_len = 0;
    uint64_t v = val;
    do {
        temp[temp_len++] = (char)('0' + (v % 10ULL));
        v /= 10ULL;
    } while (v > 0);

    if (temp_len + 1 > out_buf_size) {
        return COUNTER_CODEC_INVALID;
    }

    /* Reverse digits to produce canonical big-endian decimal representation */
    for (size_t i = 0; i < temp_len; i++) {
        out_buf[i] = temp[temp_len - 1 - i];
    }
    out_buf[temp_len] = '\0';
    *out_len = temp_len;

    return COUNTER_CODEC_OK;
}
