#include <stdio.h>
#include <string.h>
#include <assert.h>
#include "../native/counter_codec.h"

/* Tests the absent counter path which outputs initial value "1" */
static void test_absent(void) {
    char out[COUNTER_CODEC_BUFFER_SIZE];
    size_t out_len = 0;
    int rc = counter_codec_absent(out, sizeof(out), &out_len);
    assert(rc == COUNTER_CODEC_OK);
    assert(out_len == 1);
    assert(strcmp(out, "1") == 0);
}

/* Tests valid decimal inputs and their expected incremented outputs */
static void test_valid_increments(void) {
    struct {
        const char *input;
        const char *expected;
    } cases[] = {
        { "0", "1" },
        { "9", "10" },
        { "21", "22" },
        { "99", "100" },
        { "9007199254740993", "9007199254740994" },
        { "9223372036854775806", "9223372036854775807" }, /* INT64_MAX - 1 -> INT64_MAX */
    };
    size_t num_cases = sizeof(cases) / sizeof(cases[0]);
    for (size_t i = 0; i < num_cases; i++) {
        char out[COUNTER_CODEC_BUFFER_SIZE];
        size_t out_len = 0;
        int rc = counter_codec_parse_and_increment(
            cases[i].input, strlen(cases[i].input), out, sizeof(out), &out_len);
        assert(rc == COUNTER_CODEC_OK);
        assert(out_len == strlen(cases[i].expected));
        assert(strcmp(out, cases[i].expected) == 0);
    }
}

/* Tests malformed inputs that must be rejected with COUNTER_CODEC_INVALID */
static void test_invalid_inputs(void) {
    const char *invalid_cases[] = {
        "",                     /* empty string */
        "00",                   /* double zero */
        "01",                   /* leading zero */
        "09",                   /* leading zero */
        "007",                  /* multiple leading zeros */
        "+1",                   /* explicit plus sign */
        "-1",                   /* negative sign */
        " 1",                   /* leading space */
        "1 ",                   /* trailing space */
        "1\n",                  /* newline */
        "1\r",                  /* carriage return */
        "1.0",                  /* float */
        "1a",                   /* alphanumeric */
        "abc",                  /* non-numeric */
        " 99 ",                 /* surrounded whitespace */
    };
    size_t num_cases = sizeof(invalid_cases) / sizeof(invalid_cases[0]);
    for (size_t i = 0; i < num_cases; i++) {
        char out[COUNTER_CODEC_BUFFER_SIZE];
        size_t out_len = 0;
        int rc = counter_codec_parse_and_increment(
            invalid_cases[i], strlen(invalid_cases[i]), out, sizeof(out), &out_len);
        assert(rc == COUNTER_CODEC_INVALID);
    }

    /* Embedded NUL byte check */
    char embedded_nul[] = { '1', '\0', '2' };
    char out[COUNTER_CODEC_BUFFER_SIZE];
    size_t out_len = 0;
    int rc = counter_codec_parse_and_increment(
        embedded_nul, sizeof(embedded_nul), out, sizeof(out), &out_len);
    assert(rc == COUNTER_CODEC_INVALID);
}

/* Tests values at or above INT64_MAX that must return COUNTER_CODEC_OVERFLOW */
static void test_overflow_inputs(void) {
    const char *overflow_cases[] = {
        "9223372036854775807",  /* INT64_MAX */
        "9223372036854775808",  /* INT64_MAX + 1 */
        "9999999999999999999",  /* 19 digits max decimal */
        "18446744073709551615", /* UINT64_MAX (20 digits) */
        "10000000000000000000", /* 20 digits */
        "99999999999999999999", /* 20 digits */
    };
    size_t num_cases = sizeof(overflow_cases) / sizeof(overflow_cases[0]);
    for (size_t i = 0; i < num_cases; i++) {
        char out[COUNTER_CODEC_BUFFER_SIZE];
        size_t out_len = 0;
        int rc = counter_codec_parse_and_increment(
            overflow_cases[i], strlen(overflow_cases[i]), out, sizeof(out), &out_len);
        assert(rc == COUNTER_CODEC_OVERFLOW);
    }
}

int main(void) {
    test_absent();
    test_valid_increments();
    test_invalid_inputs();
    test_overflow_inputs();
    printf("native_counter_test: all tests passed successfully.\n");
    return 0;
}
