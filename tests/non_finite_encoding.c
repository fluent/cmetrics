/* -*- Mode: C; tab-width: 4; indent-tabs-mode: nil; c-basic-offset: 4 -*- */

/*  CMetrics
 *  ========
 *  Copyright 2026 The CMetrics Authors
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

/*
 * A double can hold NaN and the infinities, and every text encoder has to
 * decide what to do with them: snprintf() renders "nan"/"inf", which is not a
 * valid token in any format we emit. These checks pin down the contract per
 * format, so a future change cannot quietly reintroduce an unparseable payload.
 */

#include <math.h>
#include <string.h>

#include <cmetrics/cmetrics.h>
#include <cmetrics/cmt_gauge.h>
#include <cmetrics/cmt_summary.h>
#include <cmetrics/cmt_histogram.h>
#include <cmetrics/cmt_encode_prometheus.h>


#ifdef CMT_HAVE_PROMETHEUS_TEXT_DECODER
#include <cmetrics/cmt_decode_prometheus.h>
#endif

#include "cmt_tests.h"

#define NF_TIMESTAMP 1700000000000000000ULL

/*
 * One gauge per non-finite value plus one finite reference gauge. The names are
 * chosen so that no output can accidentally contain the lowercase tokens the
 * checks below look for, and the finite sibling proves a non-finite sample is
 * handled on its own instead of taking the rest of the context with it.
 */
static struct cmt *create_context_with_non_finite_gauges(void)
{
    struct cmt *cmt;
    struct cmt_gauge *gauge;

    cmt_initialize();

    cmt = cmt_create();
    if (cmt == NULL) {
        return NULL;
    }

    gauge = cmt_gauge_create(cmt, "cmttest", "nf", "alpha", "sample alpha", 0, NULL);
    if (gauge != NULL) {
        cmt_gauge_set(gauge, NF_TIMESTAMP, NAN, 0, NULL);
    }

    gauge = cmt_gauge_create(cmt, "cmttest", "nf", "bravo", "sample bravo", 0, NULL);
    if (gauge != NULL) {
        cmt_gauge_set(gauge, NF_TIMESTAMP, INFINITY, 0, NULL);
    }

    gauge = cmt_gauge_create(cmt, "cmttest", "nf", "charlie", "sample charlie", 0, NULL);
    if (gauge != NULL) {
        cmt_gauge_set(gauge, NF_TIMESTAMP, -INFINITY, 0, NULL);
    }

    gauge = cmt_gauge_create(cmt, "cmttest", "nf", "delta", "sample delta", 0, NULL);
    if (gauge != NULL) {
        cmt_gauge_set(gauge, NF_TIMESTAMP, 1.5, 0, NULL);
    }

    return cmt;
}

/* No encoder may leak the spelling snprintf() uses for these values */
static void assert_no_snprintf_tokens(cfl_sds_t buf)
{
    TEST_CHECK(strstr(buf, "nan") == NULL);
    TEST_CHECK(strstr(buf, "inf") == NULL);
    TEST_CHECK(strstr(buf, "-inf") == NULL);
}

/*
 * The exposition format defines NaN/+Inf/-Inf as the only spellings for these
 * sample values, so a scraper can read them back.
 */
void test_prometheus_tokens(void)
{
    cfl_sds_t buf;
    struct cmt *cmt;

    cmt = create_context_with_non_finite_gauges();
    TEST_CHECK(cmt != NULL);

    buf = cmt_encode_prometheus_create(cmt, CMT_TRUE);
    TEST_CHECK(buf != NULL);

    if (buf != NULL) {
        TEST_CHECK(strstr(buf, "cmttest_nf_alpha NaN") != NULL);
        TEST_CHECK(strstr(buf, "cmttest_nf_bravo +Inf") != NULL);
        TEST_CHECK(strstr(buf, "cmttest_nf_charlie -Inf") != NULL);
        TEST_CHECK(strstr(buf, "cmttest_nf_delta 1.5") != NULL);

        assert_no_snprintf_tokens(buf);

        cmt_encode_prometheus_destroy(buf);
    }

    cmt_destroy(cmt);
}

#ifdef CMT_HAVE_PROMETHEUS_TEXT_DECODER
/*
 * What we emit must read back as what we parsed: encode, decode and encode
 * again have to produce the same text, otherwise a scraper that forwards our
 * output would see different values than the pipeline produced.
 */
void test_prometheus_round_trip(void)
{
    cfl_sds_t first;
    cfl_sds_t second;
    struct cmt *cmt;
    struct cmt *decoded;

    cmt = create_context_with_non_finite_gauges();
    TEST_CHECK(cmt != NULL);

    first = cmt_encode_prometheus_create(cmt, CMT_TRUE);
    TEST_CHECK(first != NULL);

    if (first != NULL) {
        decoded = NULL;

        TEST_CHECK(cmt_decode_prometheus_create(&decoded, first,
                                                cfl_sds_len(first), NULL) == 0);

        if (decoded != NULL) {
            second = cmt_encode_prometheus_create(decoded, CMT_TRUE);
            TEST_CHECK(second != NULL);

            if (second != NULL) {
                TEST_CHECK(strcmp(second, first) == 0);
                cmt_encode_prometheus_destroy(second);
            }

            cmt_decode_prometheus_destroy(decoded);
        }

        cmt_encode_prometheus_destroy(first);
    }

    cmt_destroy(cmt);
}
#endif

TEST_LIST = {
    {"prometheus_tokens", test_prometheus_tokens},
#ifdef CMT_HAVE_PROMETHEUS_TEXT_DECODER
    {"prometheus_round_trip", test_prometheus_round_trip},
#endif
    { 0 }
};
