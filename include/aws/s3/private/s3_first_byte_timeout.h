#ifndef AWS_S3_FIRST_BYTE_TIMEOUT_H
#define AWS_S3_FIRST_BYTE_TIMEOUT_H

/**
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0.
 */

#include <aws/s3/s3.h>

#include <aws/common/priority_queue.h>

AWS_PUSH_SANE_WARNING_LEVEL

/* The minimum number of successful requests that the controller collects before it sets a timeout. */
#define AWS_S3_FIRST_BYTE_TIMEOUT_MIN_WARMUP_SAMPLES 10

/* The capacity of the hedge budget, in 1/100 tokens: 10 tokens. */
#define AWS_S3_FIRST_BYTE_TIMEOUT_BUDGET_CAPACITY_CENTITOKENS 1000

/**
 * The adaptive first-byte timeout for one type of request.
 *
 * Sometimes, S3 is extremely slow responding to an upload.
 * In these cases, it's much faster to cancel and resend the upload,
 * vs waiting 5sec for the slow response.
 *
 * Typically, S3 responds to an upload in 0.2sec after the request is fully received.
 * But occasionally (about 0.1%) it takes 5sec to respond.
 * In a large 30GiB file upload, you can expect about 4 parts to suffer from
 * a slow response. If one of these parts is near the end of the file,
 * then we end up sitting around doing nothing for up to 5sec, waiting
 * for this final slow upload to complete.
 *
 * We use the response_first_byte_timeout HTTP option to cancel uploads
 * suffering from a slow response. But how should we set it? A fast 100Gbps
 * machine definitely wants it! But a slow computer does not. A slow computer
 * would be better off waiting 5sec for the response, vs re-uploading the whole request.
 *
 * The client has one controller for UploadPart requests, one controller for PutObject requests, and one controller
 * for GetObject requests (GET hedging). The controllers do not share samples, because the response times of the
 * request types are very different. The warmup samples show the cost of a new attempt. For UploadPart and PutObject,
 * a new attempt sends the full body again, so the warmup uses the full request time. For GetObject, the client
 * cancels the request before the body starts, so the warmup uses the response to first byte time.
 *
 * The current algorithm:
 * 1. Start without a timeout value. After max(10, # of ideal connections) requests completed, we know the average of
 *      how long the request takes. We decide if it's worth to set a timeout value or not. (If the average of request
 *      takes more than 5 secs or not).
 * 2. If it is worth to retry, start with a timeout value from max(1 sec, P90 of the initial samples). The P90 is the
 *      nearest-rank P90 of all initial samples: the smallest value that is larger than or equal to 90% of the samples.
 * 3. If a request finishes successfully, use the mean response_to_first_byte_time + g_expect_timeout_offset_ms as
 *      our expected timeout value. (TODO: The real expected timeout value should be a P99 of all the requests.)
 *      The mean is the arithmetic mean of the first 64 samples. After that, each sample moves the mean by 1/64 of the
 *      difference (EWMA). Thus, the mean follows a change of the network on a client that runs for a long time.
 *  3.1 Adjust the current timeout value against the expected timeout value, via 0.99 * <current timeout> + 0.01 *
 *      <expected timeout> to get closer to the expected timeout value.
 * 4. If request had timed out. We check the timeout rate.
 *  4.1 If timeout rate is larger than 0.1%, we increase the timeout value by 100ms (Check the timeout value when the
 *      request was made, if the updated timeout value is larger than the expected, skip update).
 *  4.2 If timeout rate is larger than 1%, we increase the timeout value by 1 secs (If needed). And clear the rate
 *      to get the exact rate with new timeout value.
 *  4.3 Once the timeout value is larger than 5 secs, we stop the process.
 * 5. The hedge budget limits the number of timeouts. The budget starts with 10 tokens. A success adds 0.05 tokens,
 *      and a timeout removes 1 token. The controller gives a timeout only while 1 token or more is available. Thus,
 *      timeouts stay below approximately 4.8% (0.05 / 1.05) of the requests, also during a broad slowdown. Successes,
 *      not time, refill the budget. The budget does not change the timeout value of steps 3 and 4.
 *  5.1 A timeout removes 1 token also if the budget becomes negative. Many requests that are in flight at the same
 *      time can reach their timeout together. Successes pay back all of these timeouts before the controller gives a
 *      timeout again. Thus, such a wave does not escape the limit of step 5.
 *
 * The controller does not use the client. The caller gives it the results of the requests, and sends the next
 * requests with the value of `aws_s3_first_byte_timeout_controller_get_timeout_ms()`. The controller is not thread
 * safe. The caller must hold a lock.
 */
struct aws_s3_first_byte_timeout_controller {
    struct aws_allocator *allocator;

    /* The number of successful requests that the controller collects before it decides to set a timeout or not. */
    uint32_t num_warmup_samples;

    bool stop_timeout;

    /**
     * The first-byte timeout value in ms. Zero during the warmup and after a stop. A hedge budget with less than 1
     * token pauses the timeout, but does not change this value.
     */
    size_t timeout_ms;

    /**
     * The hedge budget, in 1/100 tokens. Integer units make the budget arithmetic exact. The budget is negative after
     * more timeouts than tokens.
     */
    int64_t budget_centitokens;

    /* Total number of successful requests */
    uint64_t num_successful_requests;

    /* Total number of requests that reached the first-byte timeout. Each one is a hedge. */
    uint64_t num_timeouts;

    /* Stats for the request time of the warmup requests */
    struct {
        uint64_t sum_ns;
        uint64_t num_samples;
        bool collecting_p90;
        struct aws_priority_queue p90_samples;
    } initial_request_time;

    /* Track the timeout rate. */
    struct {
        uint64_t num_completed;
        uint64_t num_failed;
    } timeout_rate_tracking;

    /* Stats for the response to first byte time of tracked succeed requests */
    struct {
        uint64_t mean_ns;
        uint64_t num_samples;
    } response_to_first_byte_time;
};

AWS_EXTERN_C_BEGIN

AWS_S3_API
extern const size_t g_expect_timeout_offset_ms;

/**
 * Initializes the controller without a timeout. The controller collects `num_warmup_samples` successful requests
 * before it sets a timeout. `num_warmup_samples` must be AWS_S3_FIRST_BYTE_TIMEOUT_MIN_WARMUP_SAMPLES or more.
 */
AWS_S3_API
void aws_s3_first_byte_timeout_controller_init(
    struct aws_s3_first_byte_timeout_controller *controller,
    struct aws_allocator *allocator,
    uint32_t num_warmup_samples);

AWS_S3_API
void aws_s3_first_byte_timeout_controller_clean_up(struct aws_s3_first_byte_timeout_controller *controller);

/**
 * Records a successful request, and adds 0.05 tokens to the hedge budget. The warmup uses `request_time_ns` to decide
 * if a timeout is necessary, and to set the first timeout. After the warmup, the controller moves the timeout toward
 * the mean of `response_to_first_byte_time_ns` plus g_expect_timeout_offset_ms.
 */
AWS_S3_API
void aws_s3_first_byte_timeout_controller_record_success(
    struct aws_s3_first_byte_timeout_controller *controller,
    uint64_t request_time_ns,
    uint64_t response_to_first_byte_time_ns);

/**
 * Records a request that reached its first-byte timeout, and removes 1 token from the hedge budget, also if the budget
 * becomes negative. `request_timeout_ms` is the timeout that the request used. Returns true if the timeout rate is more
 * than 1%.
 */
AWS_S3_API
bool aws_s3_first_byte_timeout_controller_record_timeout(
    struct aws_s3_first_byte_timeout_controller *controller,
    size_t request_timeout_ms);

/**
 * Returns the first-byte timeout in ms for the next request. Returns 0 if the next request must have no timeout:
 * during the warmup, after a stop, or while the hedge budget has less than 1 token.
 */
AWS_S3_API
size_t aws_s3_first_byte_timeout_controller_get_timeout_ms(
    const struct aws_s3_first_byte_timeout_controller *controller);

AWS_EXTERN_C_END
AWS_POP_SANE_WARNING_LEVEL

#endif /* AWS_S3_FIRST_BYTE_TIMEOUT_H */
